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
package wvlet.lang.engine

import wvlet.uni.test.UniTest

import java.io.File
import java.nio.file.Files
import scala.jdk.CollectionConverters.*

/**
  * The engine reads an expression's `display` only to print it: a decision that compares display
  * text merges expressions that print alike (plans/2026-11-29-engine-expression-identity.md, PR 5).
  * Matching uses [[wvlet.lang.engine.expr.ExprId]] or [[wvlet.lang.engine.expr.ValueId]]
  */
class DisplayTextTest extends UniTest:
  import DisplayTextTest.*

  test("read display text only to print it") {
    val uses = sources.flatMap { f =>
      val lines = Files.readAllLines(f.toPath).asScala.toIndexedSeq
      val path  = root.toPath.relativize(f.toPath).toString
      if ownDisplay.exists(path.endsWith) then
        Nil
      else
        lines
          .indices
          .flatMap { i =>
            nonPrintingUses(code(lines(i)), lines.lift(i + 1).map(code).getOrElse(""))
              .filterNot(u =>
                allowed.exists((file, text) => path.endsWith(file) && u.contains(text))
              )
              .map(u => s"${path}:${i + 1}: ${u}")
          }
    }
    uses shouldBe Nil
  }

  test("read the sources of every platform") {
    val names = sources.map(_.getName)
    Seq("ExprId.scala", "ParquetFolder.scala", "ClusterAccelerator.scala").foreach { n =>
      names shouldContain n
    }
  }

  test("find display text used as a key or compared") {
    Seq(
      "if x.display == y.display =>",
      "val common = branches.map(_.map(_.display).toSet)",
      "common.contains(c.display)",
      "s.canon.flatten.distinctBy(_.display)",
      "calls.indexWhere(_.display == c.display)",
      "Conjunct(e, Map(e.display -> 1))",
      "estimates.computeIfAbsent(cond.display, _ => evaluate(cond))",
      "counts.get(from.display).foreach(n => b += to.display -> n)",
      "val key = e.display"
    ).foreach { line =>
      (line -> nonPrintingUses(line, "").nonEmpty) shouldBe (line -> true)
    }
  }

  test("accept display text in printed text") {
    Seq(
      "def display: String = s\"#${index}\"",
      "def display: String = inner.display",
      "override def toString: String = display",
      "s\"(${keys.map(_.display).mkString(\", \")})\"",
      "s\"(${leftKeys.map(_.display).mkString(\",\")} = ${r.display})\"",
      ".newException(s\"Unknown window call: ${call.display}\")"
    ).foreach { line =>
      (line -> nonPrintingUses(line, "")) shouldBe (line -> Nil)
    }
  }

end DisplayTextTest

object DisplayTextTest:
  private val root: File = Iterator
    .iterate(File(sys.props("user.dir")).getAbsoluteFile)(_.getParentFile)
    .takeWhile(_ != null)
    .find(d => File(d, "wvlet-engine").isDirectory)
    .getOrElse(fail("No wvlet-engine folder above the working directory"))

  private def fail(msg: String): Nothing = throw AssertionError(msg)

  // The engine's shared sources, those of its platforms, and the GPU module
  private val sources: Seq[File] = (
    File(root, "wvlet-engine") +: File(root, "wvlet-engine").listFiles.toSeq :+
      File(root, "wvlet-engine-gpu")
  ).map(File(_, "src/main"))
    .filter(_.isDirectory)
    .flatMap { d =>
      Files.walk(d.toPath).iterator().asScala.map(_.toFile).filter(_.getName.endsWith(".scala"))
    }
    .sortBy(_.getPath)

  // A line without its `//` comment and Scaladoc
  private def code(line: String): String =
    val t = line.trim
    if t.startsWith("*") || t.startsWith("/*") then
      ""
    else
      val i = line.indexOf("//")
      if i >= 0 && !line.substring(0, i).contains("\"") then
        line.substring(0, i)
      else
        line

  private val use = raw"\.display\b".r

  // Files whose `display` reads are of another class's (uni's IOPath)
  private val ownDisplay = Seq("catalog/RemoteFiles.scala")

  /** Reads that don't print, by file and text, with the reason each can't merge expressions */
  private val allowed = Seq(
    // An aggregate's output column is named by its call for plans; columns bind by position
    "plan/Binder.scala" -> "Field(c.display, c.ptype, variant = passes)"
  )

  /**
    * The reads of `display` on a line that don't print it. A read prints when it is in a `${...}`
    * of an interpolated string (also when the `}` closes it right after a line break), when the
    * read display texts are joined with `mkString`, or when it is the body of a `display`,
    * `toString`, or `details` definition
    */
  private[engine] def nonPrintingUses(line: String, next: String): Seq[String] =
    val t = line.trim
    if t.matches(raw"((override\s+)?(protected\s+)?def\s+(display|toString|details)\b.*)") &&
      !t.contains("==") && !t.contains("->")
    then
      Nil
    else
      use
        .findAllMatchIn(line)
        .filterNot { m =>
          val before = line.substring(0, m.start)
          val after  = line.substring(m.end)
          inInterpolation(before) || after.startsWith("}") || (
            after.startsWith(")") && (
              after.drop(1).startsWith(".mkString") ||
                after.drop(1).isEmpty && next.trim.startsWith(".mkString")
            )
          )
        }
        .map(_ => t)
        .toSeq
        .distinct

  // Whether an interpolation `${` opened before is still open
  private def inInterpolation(before: String): Boolean =
    var depth = 0
    var open  = 0
    var i     = 0
    while i < before.length do
      if before.startsWith("${", i) then
        open += 1
        depth = 0
        i += 2
      else
        before.charAt(i) match
          case '{' if open > 0 =>
            depth += 1
          case '}' if open > 0 =>
            if depth == 0 then
              open -= 1
            else
              depth -= 1
          case _ =>
        i += 1
    open > 0

end DisplayTextTest
