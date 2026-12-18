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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.catalog.lstore.WorkspaceMerge.Conflict
import wvlet.lang.lstore.text.TextLines
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*

/**
  * A merge resolver: a command that settles the open conflicts of a staged merge. It reads one JSON
  * object per conflict on standard input (`merge_id`, `workspace`, `path`, `reason`, and `base`,
  * `ours`, `theirs`, and `text` with git's markers as UTF-8 text, null for a missing side or binary
  * file) and writes one JSON object per conflict it settles: `workspace`, `path`, and `using`
  * (`ours`, `theirs`, or `base`), `text`, or `base64` with the file's content. Conflicts it leaves
  * out stay open
  */
object MergeResolver extends MergeResolverCompatImpl:

  /** How long a resolver may run */
  val TimeoutMillis: Long = 10L * 60 * 1000

  /** The input line of conflict `c` of merge `mergeId`, reading sides with `read` */
  def inputLine(mergeId: String, c: Conflict, read: WorkspaceEntry => Array[Byte]): String =
    def text(e: Option[WorkspaceEntry]): JSONValue =
      e.filter(x => x.bytes <= TextLines.MaxTextBytes && TextLines.textType(x.contentType))
        .flatMap(x => TextLines.decode(read(x)))
        .fold[JSONValue](JSONNull())(JSONString(_))
    JSONObject(
      Seq(
        "merge_id"  -> JSONString(mergeId),
        "workspace" -> JSONString(c.name),
        "path"      -> JSONString(c.path),
        "reason"    -> JSONString(c.reason.toString.toLowerCase),
        "base"      -> text(c.base),
        "ours"      -> text(c.ours),
        "theirs"    -> text(c.theirs),
        "text"      -> WorkspaceMerge.markedText(c, read).fold[JSONValue](JSONNull())(JSONString(_))
      )
    ).toJSON

  /** The (workspace, path, resolution) of each output line of a resolver */
  def resolutions(lines: Seq[String]): Seq[(String, String, LogWarehouse.ResolveUsing)] = lines
    .map(_.trim)
    .filter(_.nonEmpty)
    .map { line =>
      def bad(why: String) = StatusCode
        .INVALID_ARGUMENT
        .newException(s"The merge resolver wrote an invalid line (${why}): ${line.take(200)}")
      val o =
        try
          JSON.parse(line) match
            case o: JSONObject =>
              o
            case _ =>
              throw bad("not a JSON object")
        catch
          case e: Exception if !e.isInstanceOf[wvlet.lang.api.WvletLangException] =>
            throw bad(e.getMessage)
      def str(k: String): Option[String] = o
        .get(k)
        .collect { case JSONString(s) =>
          s
        }
      val using =
        (str("using"), str("text"), str("base64")) match
          case (Some(side), None, None) if Seq("ours", "theirs", "base").contains(side) =>
            LogWarehouse.ResolveUsing.of(side)
          case (None, Some(t), None) =>
            LogWarehouse.ResolveUsing.File(t.getBytes(java.nio.charset.StandardCharsets.UTF_8))
          case (None, None, Some(b)) =>
            try
              LogWarehouse.ResolveUsing.File(java.util.Base64.getDecoder.decode(b))
            catch
              case e: IllegalArgumentException =>
                throw bad(s"invalid base64: ${e.getMessage}")
          case _ =>
            throw bad("give one of using: ours|theirs|base, text, or base64")
      (
        str("workspace").getOrElse(throw bad("no workspace")),
        str("path").getOrElse(throw bad("no path")),
        using
      )
    }

end MergeResolver

/** Runs a resolver command, on platforms that can start processes */
trait MergeResolverCompat:
  /**
    * Runs `command` with a shell, writing `input` lines to its standard input; returns its standard
    * output lines. Fails when it exits non-zero or runs over `timeoutMillis`
    */
  def runCommand(command: String, input: Seq[String], timeoutMillis: Long): Seq[String]
