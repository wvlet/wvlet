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

import wvlet.lang.engine.catalog.lstore.LogChangesets.Changeset
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.text.LineDiff
import wvlet.lang.lstore.text.TextLines

/**
  * Blame of workspace text files: for each line, the changeset that last changed it, found by
  * replaying the path's changes over the retained log with line diffs. Renames aren't followed, and
  * lines older than the retained, readable history name the version it starts at, with no
  * transaction
  */
object WorkspaceBlame:

  /** The columns of `blame(docs, ...)` */
  val schema: Schema = Schema(
    IndexedSeq(
      Field("path", PType.Str),
      Field("line", PType.Int64),
      Field("text", PType.Str),
      Field("version", PType.Int64),
      Field("tx_ordinal", PType.Int64),
      Field("tx_id", PType.Str),
      Field("author", PType.Str),
      Field("time", PType.TimestampTz),
      Field("message", PType.Str)
    )
  )

  /** Where a line came from: a changeset, or None for a line older than the retained log */
  case class Line(text: String, version: Long, changeset: Option[Changeset])

  /**
    * The lines of each text file of workspace `id` at `view` whose path `matches`, in path order;
    * `read` reads an entry's bytes. Binary files are left out. Every matching path is under
    * `folder` (`""` for all)
    */
  def of(
      catalog: LogCatalog,
      view: CatalogView,
      id: LogId,
      matches: String => Boolean,
      read: WorkspaceEntry => Array[Byte],
      folder: String = ""
  ): Seq[(String, IndexedSeq[Line])] =
    // Objects of versions below the retention floor may be deleted already
    val from = (LogChangesets.firstKept(catalog, view) - 1).max(
      catalog.retention.floorOf(catalog.branchId).of(id)
    )
    val start = catalog.at(from)
    val now   = LogWorkspaces.entries(view, id, matches, folder).map((p, e, _) => p -> e).toSeq
    def decode(e: WorkspaceEntry): Option[IndexedSeq[String]] =
      if e.bytes > TextLines.MaxTextBytes || !TextLines.textType(e.contentType) then
        None
      else
        TextLines.decode(read(e)).map(TextLines.split)
    // The latest files are read once, to tell text from binary and again as the last version
    val current = now.map((_, e) => e -> decode(e)).toMap
    def textOf(e: WorkspaceEntry): Option[IndexedSeq[String]] = current.getOrElse(e, decode(e))
    val texts                                                 =
      now
        .collect {
          case (p, e) if current(e).isDefined =>
            p
        }
        .toSet
    if texts.isEmpty then
      return Nil
    val lines = scala.collection.mutable.Map.empty[String, IndexedSeq[Line]]
    LogWorkspaces
      .entries(start, id, texts, folder)
      .foreach { (p, e, _) =>
        lines(p) = textOf(e).getOrElse(IndexedSeq.empty).map(Line(_, from, None))
      }
    val seqs = texts.iterator.flatMap(view.pathChangeSeqs(id, _, from)).toSeq.distinct.sorted
    LogWorkspaces
      .changesAt(catalog, id, seqs, folder)
      .filter(c => texts(c.path))
      .foreach { c =>
        c.neu match
          case None =>
            lines.remove(c.path)
          case Some(e) =>
            val after  = textOf(e).getOrElse(IndexedSeq.empty)
            val before = lines.getOrElse(c.path, IndexedSeq.empty)
            lines(c.path) = attribute(before, after, Line(_, c.changeset.get.seq, c.changeset))
      }
    now.collect {
      case (p, _) if texts(p) =>
        p -> lines.getOrElse(p, IndexedSeq.empty)
    }

  end of

  // The lines of `after`: those a line diff matches keep their origin, the others get `fresh`'s
  private def attribute(
      before: IndexedSeq[Line],
      after: IndexedSeq[String],
      fresh: String => Line
  ): IndexedSeq[Line] =
    val out = IndexedSeq.newBuilder[Line]
    var a   = 0
    var b   = 0
    LineDiff
      .diff(before.map(_.text), after)
      .foreach { h =>
        while b < h.bStart do
          out += before(a).copy(text = after(b))
          a += 1
          b += 1
        while b < h.bEnd do
          out += fresh(after(b))
          b += 1
        a = h.aEnd
      }
    while b < after.size do
      out += before(a).copy(text = after(b))
      a += 1
      b += 1
    out.result()

  /** The rows of [[schema]] for the lines [[of]] gives */
  def rows(files: Seq[(String, IndexedSeq[Line])]): Seq[Seq[Any]] = files.flatMap { (p, ls) =>
    ls.zipWithIndex
      .map { (l, i) =>
        val c = l.changeset
        Seq(
          p,
          (i + 1).toLong,
          l.text.stripSuffix("\n").stripSuffix("\r"),
          l.version,
          c.map(_.ordinal.toLong).getOrElse(null),
          c.map(_.tx.txId).orNull,
          c.map(_.tx.author).orNull,
          c.map(_.batch.timeMillis * 1000L).getOrElse(null),
          c.flatMap(_.message).orNull
        )
      }
  }

end WorkspaceBlame
