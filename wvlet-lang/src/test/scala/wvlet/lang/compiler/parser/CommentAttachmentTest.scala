/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.compiler.parser

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.LocalFile
import wvlet.lang.compiler.SourceFile
import wvlet.lang.compiler.SourceIO
import wvlet.lang.model.SyntaxTreeNode
import wvlet.lang.model.plan.EmptyRelation
import wvlet.lang.model.plan.LogicalPlan
import wvlet.uni.test.UniTest

import java.util.IdentityHashMap
import scala.annotation.tailrec

/**
  * Compares the comments of parsed texts with the rule written down as a search over sorted nodes
  */
class CommentAttachmentTest extends UniTest:

  private case class Attached(
      comments: List[TokenData[?]] = Nil,
      postComments: List[TokenData[?]] = Nil
  )

  /** The nodes of a plan, each once: a node can be at two places of a plan */
  private def nodesOf(plan: LogicalPlan): List[SyntaxTreeNode] =
    val seen = IdentityHashMap[SyntaxTreeNode, SyntaxTreeNode]()
    plan.collectAllNodes.filter(n => seen.put(n, n) == null)

  private def attachedComments(plan: LogicalPlan): List[Attached] = nodesOf(plan).map(n =>
    Attached(n.comments, n.postComments)
  )

  private def commentsOf(src: SourceFile): List[TokenData[?]] =
    val config = ScannerConfig(skipComments = true)
    if src.isSQL then
      val s = SqlScanner(src, config)
      while s.nextToken().token != SqlToken.EOF do
        (
      )
      s.getCommentTokens()
    else
      val s = WvletScanner(src, config)
      while s.nextToken().token != WvletToken.EOF do
        (
      )
      s.getCommentTokens()

  private def expectedComments(plan: LogicalPlan, src: SourceFile): List[Attached] =
    val result                          = IdentityHashMap[SyntaxTreeNode, Attached]()
    def of(n: SyntaxTreeNode): Attached = result.getOrDefault(n, Attached())
    def comment(n: SyntaxTreeNode, c: TokenData[?]): Unit = result.put(
      n,
      of(n).copy(comments = c :: of(n).comments)
    )
    def postComment(n: SyntaxTreeNode, c: TokenData[?]): Unit = result.put(
      n,
      of(n).copy(postComments = c :: of(n).postComments)
    )

    @tailrec
    def loop(rest: List[TokenData[?]], nodes: List[SyntaxTreeNode]): List[TokenData[?]] =
      nodes match
        case Nil =>
          rest
        case n :: (next @ m :: _) if n.span.start == m.span.start =>
          loop(rest, next)
        case n :: next =>
          val (before, others) = rest.span(_.span.end <= n.span.start)
          val line             = src.offsetToLine(n.span.end)
          val (after, left)    = others.span(c =>
            n.span.end <= c.span.start && src.offsetToLine(c.span.end) == line
          )
          before.foreach(comment(n, _))
          after.foreach(postComment(n, _))
          loop(left, next)

    // The sort is stable
    val sorted = plan
      .collectAllNodes
      // The source of `select 1` prints nothing
      .filter(n => n.span.nonEmpty && !n.isInstanceOf[EmptyRelation])
      .sortBy(n => (n.span.start, -n.span.end))
    sorted
      .headOption
      .foreach { root =>
        loop(commentsOf(src).sortBy(_.span.end), sorted).foreach(postComment(root, _))
      }
    nodesOf(plan).map(of)

  end expectedComments

  private def parsedUnits(units: Seq[CompilationUnit]): Seq[(CompilationUnit, LogicalPlan)] = units
    .flatMap { u =>
      // Some texts are there to be rejected
      scala.util.Try(ParserPhase.parseOnly(u)).toOption.map(u -> _)
    }

  private def parse(name: String, text: String): LogicalPlan = ParserPhase.parseOnly(
    CompilationUnit(SourceFile.fromString(name, text))
  )

  test("should attach the comments of the spec texts and the standard library by the rule") {
    val units =
      CompilationUnit.stdLib ++
        LocalFile("spec")
          .listFiles
          .flatMap(f => SourceIO.listSourceFilesRecursively(f.path))
          .map(f => CompilationUnit(SourceFile.fromFile(f)))
          .filter(u => u.sourceFile.isWv || u.sourceFile.isSQL)
    val parsed        = parsedUnits(units)
    val withComments  = parsed.filter((_, p) => attachedComments(p).exists(_ != Attached()))
    val differentOnes = parsed.collect {
      case (u, p) if attachedComments(p) != expectedComments(p, u.sourceFile) =>
        u.sourceFile.relativeFilePath
    }
    differentOnes shouldBe Nil
    info(s"${withComments.size} of ${parsed.size} texts have comments")
    (withComments.size > 100) shouldBe true
  }

  test("should find a comment that moved to the next node") {
    val src  = SourceFile.fromString("a.wv", "-- first\nfrom t\nselect a, b")
    val plan = ParserPhase.parseOnly(CompilationUnit(src))
    attachedComments(plan) shouldBe expectedComments(plan, src)
    val nodes = nodesOf(plan)
    val c     = nodes.flatMap(_.comments).head
    nodes.find(_.comments.isEmpty).foreach(_.withComment(c))
    (attachedComments(plan) == expectedComments(plan, src)) shouldBe false
  }

  for (name, text) <- Seq(
      "wv"  -> "-- before\nfrom t -- same line\nselect a, -- after a\n  b\n-- at the end",
      "sql" -> "-- before\nselect a, -- after a\n  b from t -- same line\n-- at the end"
    )
  do
    test(s"should keep every comment of a ${name} text") {
      val plan     = parse(s"a.${name}", text)
      val attached = attachedComments(plan).flatMap(a => a.comments ++ a.postComments)
      attached.map(_.str).sorted shouldBe
        Seq("-- after a", "-- at the end", "-- before", "-- same line")
      plan.postComments.map(_.str) shouldContain "-- at the end"
    }

end CommentAttachmentTest
