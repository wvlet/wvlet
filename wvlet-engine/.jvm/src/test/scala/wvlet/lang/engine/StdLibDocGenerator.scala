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

import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.lsp.{StdLibEntry, StdLibReference}
import wvlet.uni.log.LogSupport

/**
  * Generate the standard-library reference page (website/docs/syntax/stdlib-reference.md) from the
  * hand-written stdlib .wv sources, so the documented function set can never drift from the
  * implementation. Functions are grouped by category
  * ([[wvlet.lang.compiler.lsp.StdLibCategories]]); descriptions come from the `--` comments above
  * each definition, engine coverage from the `in <dialect>` scopes, and example results from
  * running each `-- @example` on the engine.
  *
  * Run with: ./sbt "engineJVM/Test/runMain wvlet.lang.engine.StdLibDocGenerator"
  */
object StdLibDocGenerator extends LogSupport:
  /** Path of the generated reference page, relative to the repository root */
  val targetPath = "website/docs/syntax/stdlib-reference.md"

  /** Regeneration command shown in the page header and in freshness-check failures */
  val regenCommand = "./sbt \"engineJVM/Test/runMain wvlet.lang.engine.StdLibDocGenerator\""

  // A signature or an example is one line: fold the line breaks of multi-line values (e.g. JSON)
  private def oneLine(s: String): String = s.replaceAll("\\s*\n\\s*", " ")
  // Outside code spans, MDX reads `<` as a JSX tag and `{` as an expression (e.g., `stop <= start`)
  private def prose(s: String): String = oneLine(s).replace("<", "\\<").replace("{", "\\{")
  // In a code span, a backtick would end the span early
  private def code(s: String): String =
    if s.contains("`") then
      s"`` ${oneLine(s)} ``"
    else
      s"`${oneLine(s)}`"

  // A JSX string attribute, as a JS string literal
  private def attr(s: String): String =
    "{\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\"}"

  /**
    * The page text. Throws when an example fails to run, so the freshness test also checks that
    * every example works
    */
  def generateMarkdown(examples: StdLibExamples = StdLibExamples()): String =
    val failures                          = List.newBuilder[String]
    def resultOf(example: String): String =
      examples.run(example) match
        case Right(r) =>
          r
        case Left(err) =>
          failures += s"${example}: ${err.linesIterator.nextOption().getOrElse("")}"
          ""

    val sb = StringBuilder()
    sb ++= s"""---
         |sidebar_label: Stdlib Reference
         |---
         |
         |import StdlibFn from '@site/src/components/StdlibFn';
         |
         |# Standard Library Reference
         |
         |<!-- Generated from wvlet-stdlib/module/standard/*.wv. DO NOT EDIT.
         |     Regenerate with: ${regenCommand} -->
         |
         |Complete listing of the functions defined in the Wvlet standard library, generated from
         |its sources and grouped by purpose. Call a function with dot syntax on a value of its
         |receiver type (`string.upper` is called as `name.upper`, `numeric.round(decimal: int)` as
         |`price.round(2)`). See [Standard Library Functions](stdlib.md) for a guided tour.
         |
         |A function defined on several types shows its receiver as `T` and lists the types
         |(`T.abs: T` for T in int, long, ...). Example results are computed by running each example
         |on the [Wvlet engine](../engines/wvlet-engine.md); try them in the
         |[Playground](https://wvlet.org/wvlet/playground/). A function marked with engines is
         |specialized for those engines only; the others have a single dialect-neutral definition
         |that serves every supported engine (DuckDB, Trino, Hive, Snowflake, and BigQuery).
         |
         || Category | Functions |
         ||----------|-----------|
         |""".stripMargin
    val sections = StdLibReference.sections
    sections.foreach { sec =>
      sb ++= s"| [${sec.category.title}](#${sec.category.id}) | ${sec.entries.size} |\n"
    }

    sections.foreach { sec =>
      sb ++= s"\n## ${sec.category.title} {#${sec.category.id}}\n"
      sb ++= s"\n${sec.category.intro}\n"
      // Overloads that share a description and engines read as one entry with several signatures
      val groups =
        sec
          .entries
          .foldLeft(List.empty[List[StdLibEntry]]) {
            case ((prev :: rest), e)
                if prev.head.name == e.name && prev.head.receivers == e.receivers &&
                  prev.head.description == e.description && prev.head.engines == e.engines =>
              (prev :+ e) :: rest
            case (acc, e) =>
              List(e) :: acc
          }
          .reverse
      groups.foreach { group =>
        val head  = group.head
        val attrs =
          List(
            Option.when(head.engines.nonEmpty)(s"engines=${attr(head.engines)}"),
            head.typeParam.map(t => s"types=${attr(t)}")
          ).flatten
        sb ++= s"\n<StdlibFn${attrs.map(" " + _).mkString}>\n\n"
        sb ++= group.map(e => code(e.signature)).mkString("", "<br/>", "\n")
        if head.description.nonEmpty then
          sb ++= s"\n${prose(head.description)}\n"
        val examples = group.flatMap(_.examples).distinct
        if examples.nonEmpty then
          sb ++= "\n"
          examples.foreach { x =>
            sb ++= s"- ${code(x)} → ${code(resultOf(x))}\n"
          }
        sb ++= "\n</StdlibFn>\n"
      }
    }

    val failed = failures.result()
    if failed.nonEmpty then
      throw IllegalStateException(
        s"${failed.size} stdlib examples failed on the engine:\n  ${failed.mkString("\n  ")}"
      )
    sb.result()

  end generateMarkdown

  def main(args: Array[String]): Unit =
    val md = generateMarkdown()
    SourceIO.writeString(targetPath, md)
    info(s"Wrote ${targetPath}")

end StdLibDocGenerator
