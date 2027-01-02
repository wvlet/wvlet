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
package wvlet.lang.cli

import wvlet.uni.cli.CliEnv
import wvlet.uni.cli.Tint

/** The headings of the help of `wvlet` and of its large groups */
private[cli] object CommandHeadings:

  /** Commands that Wvlet runs itself, which the help leaves out */
  val hidden: Set[Seq[String]] = Set(Seq("flow", "stage"))

  /** The headings of a group, each with its commands. Empty for a group that needs none */
  def of(path: Seq[String]): Seq[(String, Seq[String])] =
    path match
      case Nil =>
        Seq(
          "Query"   -> Seq("run", "compile", "convert", "repl"),
          "Project" -> Seq("init", "build", "model", "flow"),
          "Data"    -> Seq("catalog", "store", "workspace"),
          "Server"  -> Seq("server"),
          "Setup"   -> Seq("plugin", "skill", "upgrade")
        )
      case Seq("workspace") =>
        Seq(
          "Files" -> Seq("ls", "get", "put", "create", "rm", "log", "blame", "diff", "repack"),
          "Working copy" ->
            Seq(
              "clone",
              "status",
              "commit",
              "pull",
              "fetch",
              "checkout",
              "resolve",
              "mount",
              "checkpoint",
              "unmount"
            ),
          "Branches" -> Seq("branch", "sync", "revert"),
          "Merges"   ->
            Seq("merge", "rebase", "cherry-pick", "merge-conflicts", "merge-resolve", "merge-abort")
        )
      case _ =>
        Nil

  /** The `commands`, with their descriptions, under their headings */
  def sections(headings: Seq[(String, Seq[String])], commands: Seq[(String, String)]): String =
    val descriptions = commands.toMap
    val width        = commands.map(_._1.length).maxOption.getOrElse(0) + 2
    headings
      .map((heading, names) => heading -> names.filter(descriptions.contains))
      .filter(_._2.nonEmpty)
      .map { (heading, names) =>
        val lines = names.map(n =>
          s"  ${tint(n.padTo(width, ' '), Tint.brightCyan(_))} ${descriptions(n)}\n"
        )
        s"\n[${tint(heading, Tint.cyan(_))}]\n${lines.mkString}"
      }
      .mkString

  private def tint(s: String, color: String => String): String =
    if CliEnv.supportsColor then
      color(s)
    else
      s

end CommandHeadings
