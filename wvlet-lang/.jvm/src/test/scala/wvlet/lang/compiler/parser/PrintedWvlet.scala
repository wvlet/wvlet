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

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.codegen.CodeFormatterConfig
import wvlet.lang.compiler.codegen.WvletGenerator
import wvlet.lang.compiler.transform.RewriteExpr
import wvlet.lang.model.plan.LogicalPlan

/** Checks that a text printed as Wvlet, by the formatter or the SQL converter, is the same query */
object PrintedWvlet:
  import PrintedSql.*

  private def planOf(unit: CompilationUnit): LogicalPlan = RewriteExpr.rewriteOnly(
    ParserPhase.parseOnly(unit)
  )

  /** Sorted, as a comment may move to the line above */
  private def commentsOf(plan: LogicalPlan): String = plan
    .collectAllNodes
    .flatMap(n => n.comments ++ n.postComments)
    // The name of `select id` is also its expression
    .distinctBy(_.span)
    .map(_.str.dropWhile(c => c == '-' || c <= ' ' || c.isWhitespace).trim)
    .filter(_.nonEmpty)
    .sorted
    .mkString("\n")

  /**
    * Unless `isStrict`, only the code without spaces: a comment may move, and a list may break its
    * lines at other places
    */
  private def layout(text: String, isStrict: Boolean): String =
    if !isStrict then
      text
        // A doc comment
        .replaceAll("(?s)---.*?---+", "")
        .linesIterator
        .filterNot(_.trim.startsWith("--"))
        .mkString
        .replaceAll("\\s+", "")
    else
      text

  private def print(plan: LogicalPlan, isSql: Boolean = false): String = WvletGenerator(
    CodeFormatterConfig(),
    fromSQL = isSql
  ).print(plan)

  /**
    * @param isStrict
    *   whether the second print has to be the same text also when it has comments
    */
  def problemOf(unit: CompilationUnit, isStrict: Boolean = false): Result =
    try
      val plan = planOf(unit)
      val text = print(plan, unit.sourceFile.isSQL)
      problemOf(plan, commentsOf(plan), text, unit.sourceFile.isSQL, isStrict).getOrElse(Fine)
    catch
      case e if isUserError(e) =>
        NotParsed

  private def problemOf(
      plan: LogicalPlan,
      comments: String,
      text: String,
      isSql: Boolean,
      isStrict: Boolean
  ): Option[Problem] =
    try
      val unit   = CompilationUnit.fromWvletString(text)
      val again  = planOf(unit)
      val before = PlanShape.of(plan)
      val after  = PlanShape.of(again)
      if before != after && !PlanShape.preparesShow(plan) then
        Some(difference("shape", before, after, text))
      else if commentsOf(again) != comments then
        Some(difference("comments", comments, commentsOf(again), text))
      else
        val second = print(again)
        if isSql then
          // Written by the converter. The formatter may choose other names of a type
          val third = print(planOf(CompilationUnit.fromWvletString(second)))
          Option.when(layout(third, isStrict) != layout(second, isStrict))(
            difference("twice", second, third, text)
          )
        else
          Option.when(layout(second, isStrict) != layout(text, isStrict))(
            difference("twice", text, second, text)
          )
    catch
      case e if isUserError(e) =>
        Some(
          Problem(
            s"read ${e.getMessage.linesIterator.nextOption.getOrElse("")}",
            s"${text}\n${e.getMessage}"
          )
        )

end PrintedWvlet
