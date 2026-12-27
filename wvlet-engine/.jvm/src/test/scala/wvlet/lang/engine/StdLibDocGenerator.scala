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
  * Generate the Standard Library page (website/docs/syntax/stdlib.md): the hand-written intro
  * (website/docs/syntax/_stdlib-intro.md), then every function from the stdlib .wv sources, so the
  * documented function set can never drift from the implementation. Functions are grouped by
  * category ([[wvlet.lang.compiler.lsp.StdLibCategories]]); descriptions come from the `--`
  * comments above each definition, engine coverage from the `in <dialect>` scopes, and example
  * results from running each `-- @example` on the engine.
  *
  * Run with: ./sbt "engineJVM/Test/runMain wvlet.lang.engine.StdLibDocGenerator"
  */
object StdLibDocGenerator extends LogSupport:
  /** Path of the generated reference page, relative to the repository root */
  val targetPath = "website/docs/syntax/stdlib.md"

  /** Hand-written prose placed above the function list, relative to the repository root */
  val introPath = "website/docs/syntax/_stdlib-intro.md"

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

  // A JS string literal, for JSX attributes
  private def jsString(s: String): String =
    "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\""

  private def attr(s: String): String = s"{${jsString(s)}}"

  // What follows the name in an entry's heading, without the receiver type: `(pattern: string): string`
  private def headingRest(e: StdLibEntry): String =
    val call =
      if e.isTopLevel then
        e.signature
      else
        e.signature.drop(e.signature.indexOf('.') + 1)
    call.drop(e.name.length)

  // The types a member function is called on; `T` in a heading stands for them
  private def receiverText(e: StdLibEntry): Option[String] =
    Option.when(!e.isTopLevel) {
      val types = e.receivers.mkString(", ")
      if "\\bT\\b".r.findFirstIn(headingRest(e)).isDefined then
        s"T: ${types}"
      else
        types
    }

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

    val sb    = StringBuilder()
    val intro = SourceIO.readAsString(introPath).trim
    sb ++=
      s"""---
         |sidebar_label: Standard Library
         |title: Standard Library
         |description: "Every function of the Wvlet standard library by category, with signatures, the engines each runs on, and examples with their results; and how to call functions, use time zones and units, and add engine-specific variants."
         |---
         |
         |import MovedAnchors from '@site/src/components/MovedAnchors';
         |import {stdlibAnchors} from '@site/src/components/MovedAnchors/stdlibAnchors';
         |import HighlightInlineCode from '@site/src/components/HighlightInlineCode';
         |import StdlibFn, {StdlibIndex, StdlibMeta} from '@site/src/components/StdlibFn';
         |
         |<MovedAnchors to="/docs/syntax/stdlib" anchors={stdlibAnchors} />
         |
         |# Standard Library
         |
         |<!-- Generated from website/docs/syntax/_stdlib-intro.md and wvlet-stdlib/module/standard/*.wv.
         |     DO NOT EDIT. Edit those files, then regenerate with: ${regenCommand} -->
         |
         |<HighlightInlineCode>
         |
         |""".stripMargin
    sb ++= intro
    sb ++= s"""
         |
         |</HighlightInlineCode>
         |
         |## All functions
         |
         |The functions below are generated from the library sources and grouped by purpose. Each
         |function shows the types it is called on; when there are several, its signature writes the
         |receiver as `T` (`abs: T` on T: int, long, ...). Example results are computed by running
         |each example on the [Wvlet engine](../engines/wvlet-engine.md). A function marked
         |"Only on" is specialized for those engines only; the others have a single dialect-neutral
         |definition that serves every supported engine (DuckDB, Trino, Hive, Snowflake, and
         |BigQuery).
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
      val ids =
        groups.foldLeft(List.empty[String]) { (acc, g) =>
          val base = s"${sec.category.id}-${g.head.name}"
          val id   =
            Iterator
              .from(1)
              .map(i =>
                if i == 1 then
                  base
                else
                  s"${base}-${i}"
              )
              .find(!acc.contains(_))
              .get
          acc :+ id
        }
      val chips = groups
        .zip(ids)
        .flatMap((g, id) => g.map(e => s"[${jsString(id)}, ${jsString(oneLine(e.label))}]"))
      sb ++= s"\n<StdlibIndex items={[${chips.mkString(", ")}]} />\n"
      groups
        .zip(ids)
        .foreach { (group, id) =>
          val head = group.head
          sb ++= s"\n<StdlibFn id=${attr(id)}>\n\n"
          sb ++= group.map(e => code(e.name + headingRest(e))).distinct.mkString("", "<br/>", "\n")
          if head.description.nonEmpty then
            sb ++= s"\n${prose(head.description)}\n"
          val meta =
            List(
              receiverText(head).map(t => s"on=${attr(t)}"),
              Option.when(head.engines.nonEmpty)(s"engines=${attr(head.engines)}")
            ).flatten
          if meta.nonEmpty then
            sb ++= s"\n<StdlibMeta ${meta.mkString(" ")} />\n"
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
