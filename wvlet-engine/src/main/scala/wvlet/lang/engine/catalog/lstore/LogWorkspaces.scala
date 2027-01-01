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
import wvlet.lang.engine.catalog.MemTable
import wvlet.lang.engine.catalog.lstore.LogChangesets.Changeset
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LogStorage
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.ListOptions
import wvlet.uni.json.JSON

import scala.collection.mutable

/**
  * Workspaces read as relations: their entries (`from docs`, `system.workspace_files`), their path
  * changes (`changes(docs, from: a)`, formal/WvletFormal/LogCatalog/PathChanges.lean), and their
  * commits (`system.workspace_log`). A path changes when its entry's SHA-256, mode, or metadata
  * does: a repack or a put of the same bytes in another object changes nothing
  */
object LogWorkspaces:
  import CatalogOp.*

  /** The columns of an entry, as `from docs` reads them */
  val entrySchema: Schema = Schema(
    IndexedSeq(
      Field("path", PType.Str),
      Field("bytes", PType.Int64),
      Field("sha256", PType.Str),
      Field("content_type", PType.Str),
      Field("mode", PType.Str),
      Field("metadata", PType.Str),
      Field("object_path", PType.Str),
      Field("version", PType.Int64)
    )
  )

  /** The columns of `files(docs)`, and with `content` those of `read_text` or `read_bytes` */
  def filesSchemaOf(content: Option[String]): Schema =
    content match
      case None =>
        entrySchema
      case Some("blame") =>
        WorkspaceBlame.schema
      case Some(c) =>
        Schema(entrySchema.fields :+ Field(c, PType.Str))

  /** The columns of `system.workspace_files`: the workspace's name, then an entry's */
  val filesSchema: Schema = Schema(Field("workspace", PType.Str) +: entrySchema.fields)

  /** The columns `changes(docs, ...)` gives before the change columns */
  val changeSchema: Schema = Schema(
    IndexedSeq(
      Field("path", PType.Str),
      Field("old_mode", PType.Str),
      Field("new_mode", PType.Str),
      Field("old_sha256", PType.Str),
      Field("new_sha256", PType.Str),
      Field("old_object_path", PType.Str),
      Field("new_object_path", PType.Str),
      Field("bytes", PType.Int64)
    )
  )

  /** The change columns after [[changeSchema]]'s, as `changes(t, ...)` of a table has */
  val changeFields: IndexedSeq[Field] = IndexedSeq(
    Field("_change", PType.Str),
    Field("_version", PType.Int64),
    Field("_tx_ordinal", PType.Int64),
    Field("_tx_id", PType.Str),
    Field("_author", PType.Str),
    Field("_time", PType.TimestampTz)
  )

  /** The columns of `system.workspace_log` */
  val logSchema: Schema = Schema(
    IndexedSeq(
      Field("workspace", PType.Str),
      Field("version", PType.Int64),
      Field("tx_ordinal", PType.Int64),
      Field("tx_id", PType.Str),
      Field("author", PType.Str),
      Field("time", PType.TimestampTz),
      Field("message", PType.Str),
      Field("added", PType.Int64),
      Field("modified", PType.Int64),
      Field("deleted", PType.Int64),
      Field("paths", PType.ListT(PType.Str))
    )
  )

  /** What identifies an entry's content: two entries with the same key are the same file */
  def keyOf(e: WorkspaceEntry): (String, String, Seq[(String, String)]) =
    (e.sha256, e.mode, e.metadata)

  /** One path's change: its entry before and after, and the changeset (None: a net change) */
  case class PathChange(
      path: String,
      old: Option[WorkspaceEntry],
      neu: Option[WorkspaceEntry],
      changeset: Option[Changeset] = None
  ):
    /** `add`, `modify`, or `delete` */
    def kind: String =
      (old, neu) match
        case (None, _) =>
          "add"
        case (_, None) =>
          "delete"
        case _ =>
          "modify"

  /** The change of one path from `old` to `neu`, None when its key is the same */
  private def change(
      path: String,
      old: Option[WorkspaceEntry],
      neu: Option[WorkspaceEntry],
      c: Option[Changeset]
  ): Option[PathChange] =
    Option.when(old.map(keyOf) != neu.map(keyOf))(PathChange(path, old, neu, c))

  /**
    * The path changes from `old` to `neu`, the entries of one workspace in path order, by path: the
    * direct diff that `net: true` and `show diff` read
    */
  def diff(
      old: Iterator[(String, WorkspaceEntry)],
      neu: Iterator[(String, WorkspaceEntry)]
  ): Seq[PathChange] =
    val a   = old.buffered
    val b   = neu.buffered
    val out = Seq.newBuilder[PathChange]
    while a.hasNext || b.hasNext do
      val cmp =
        if !a.hasNext then
          1
        else if !b.hasNext then
          -1
        else
          a.head._1.compareTo(b.head._1)
      if cmp < 0 then
        val (p, e) = a.next()
        out += PathChange(p, Some(e), None)
      else if cmp > 0 then
        val (p, e) = b.next()
        out += PathChange(p, None, Some(e))
      else
        val (p, x) = a.next()
        val (_, y) = b.next()
        out ++= change(p, Some(x), Some(y), None)
    out.result()

  /** The most batches [[netChanges]] reads to find the paths a range changed */
  val NetChangeBatches = 256

  /**
    * The direct diff of workspace `id` from version `from` to `to` of `catalog`, as [[diff]] gives
    * it. For a short range whose batches are kept, it compares only the paths those batches put or
    * deleted, so its cost follows the changes, not the workspace's size
    */
  def netChanges(catalog: LogCatalog, id: LogId, from: Long, to: Long): Seq[PathChange] =
    val old = catalog.at(from)
    val now = catalog.at(to)
    if now.change(id).exists(_.lastFileChangeSeq <= from) then
      Nil
    else if to - from > NetChangeBatches ||
      from + 1 < LogChangesets.firstKept(catalog, catalog.latest)
    then
      diff(old.entries(id), now.entries(id))
    else
      val touched = mutable.TreeSet.empty[String]
      var all     = false
      catalog
        .batches(from + 1, to)
        .foreach { (seq, batch) =>
          batch
            .transactions
            .zipWithIndex
            .foreach { (tx, i) =>
              // An operation names a workspace the transaction created by a relative id
              def isId(w: LogId) = w == id || w.isRelative && LogId(seq, i, w.ord) == id
              tx.operations
                .filter(CatalogCodec.changesPaths)
                .map(CatalogCodec.decode)
                .foreach {
                  case PutFiles(w, files) if isId(w) =>
                    touched ++= files.map(_._1)
                  case DeleteFiles(w, paths) if isId(w) =>
                    paths.foreach { p =>
                      if p == "/" then
                        all = true
                      else if p.endsWith("/") then
                        touched ++= old.entriesUnder(id, p).map(_._1)
                      else
                        touched += p
                    }
                  case _ =>
                }
            }
        }
      if all then
        diff(old.entries(id), now.entries(id))
      else
        touched.toSeq.flatMap(p => change(p, old.entry(id, p), now.entry(id, p), None))
    end if

  end netChanges

  /**
    * Each changeset's path changes of workspace `id`, taken against the state the earlier ones left
    * (those of its batch included), starting from `start`, the workspace's state before them. Each
    * changeset's changes are in path order. With `folder` (ending in `/`), only the changes of
    * paths under it
    */
  def txChanges(
      start: CatalogReader,
      id: LogId,
      changesets: Seq[Changeset],
      folder: String = ""
  ): Seq[PathChange] =
    // The entries changed since `start`: None for a deleted path
    val changed = mutable.TreeMap.empty[String, Option[WorkspaceEntry]]
    def entry(path: String): Option[WorkspaceEntry] = changed.getOrElse(path, start.entry(id, path))
    // The live paths under folder `prefix` (all of them for "") and `folder`
    def under(prefix: String): Seq[String] =
      val from =
        if folder.startsWith(prefix) then
          folder
        else
          prefix
      val before = start.entriesUnder(id, from).map(_._1).filter(_.startsWith(prefix))
      (
        before.filterNot(changed.contains) ++
          changed
            .rangeFrom(from)
            .iterator
            .takeWhile(_._1.startsWith(from))
            .collect {
              case (p, Some(_)) if p.startsWith(prefix) =>
                p
            }
      ).toSeq
    changesets.flatMap { c =>
      val txChanged = mutable
        .TreeMap
        .empty[String, (Option[WorkspaceEntry], Option[WorkspaceEntry])]
      def set(path: String, e: Option[WorkspaceEntry]): Unit =
        if path.startsWith(folder) then
          val before = txChanged.get(path).map(_._1).getOrElse(entry(path))
          txChanged(path) = (before, e)
          changed(path) = e
      c.operations
        .foreach {
          case PutFiles(w, files) if w == id =>
            files.foreach((p, e) => set(p, Some(e)))
          case DeleteFiles(w, paths) if w == id =>
            paths.foreach { p =>
              if p == "/" then
                under("").foreach(set(_, None))
              else if p.endsWith("/") then
                under(p).foreach(set(_, None))
              else
                set(p, None)
            }
          case _ =>
        }
      txChanged.iterator.flatMap((p, oe) => change(p, oe._1, oe._2, Some(c))).toSeq
    }

  end txChanges

  /**
    * The path changes of workspace `id` (under `folder`) that the batches at `seqs` (ascending)
    * made, as [[txChanges]] gives them, reading only those batches: each against the state before
    * it
    */
  def changesAt(
      catalog: LogCatalog,
      id: LogId,
      seqs: Seq[Long],
      folder: String = ""
  ): Seq[PathChange] = catalog
    .batchesAt(seqs)
    .flatMap { (s, batch) =>
      txChanges(
        catalog.at(s - 1),
        id,
        batch.transactions.zipWithIndex.map((tx, i) => Changeset(s, i, batch, tx)),
        folder
      )
    }

  /** The row of `c`: the columns of [[changeSchema]] then [[changeFields]] */
  def changeRow(c: PathChange, net: (Long, Long)): Seq[Any] =
    Seq(
      c.path,
      c.old.map(_.mode).orNull,
      c.neu.map(_.mode).orNull,
      c.old.map(_.sha256).orNull,
      c.neu.map(_.sha256).orNull,
      c.old.map(_.objectPath).orNull,
      c.neu.map(_.objectPath).orNull,
      c.neu.orElse(c.old).map(_.bytes).getOrElse(0L),
      c.kind
    ) ++
      c.changeset
        .map(cs =>
          Seq(cs.seq, cs.ordinal.toLong, cs.tx.txId, cs.tx.author, cs.batch.timeMillis * 1000L)
        )
        // A net change spans versions: the last one, and no single transaction
        .getOrElse(Seq(net._2, null, null, null, null))

  /** The metadata of an entry as a JSON object */
  def metadataJSON(e: WorkspaceEntry): String =
    JSON.JSONObject(e.metadata.map((k, v) => k -> JSON.JSONString(v))).toJSON

  /** The row of an entry at `path`, last put at `version`: the columns of [[entrySchema]] */
  def entryRow(path: String, e: WorkspaceEntry, version: Long): Seq[Any] = Seq(
    path,
    e.bytes,
    e.sha256,
    e.contentType.orNull,
    e.mode,
    metadataJSON(e),
    e.objectPath,
    version
  )

  /**
    * The entries of workspace `id` in `view` whose paths `matches`, in path order, each with the
    * seq of its last put
    */
  def entries(
      view: CatalogReader,
      id: LogId,
      matches: String => Boolean = _ => true,
      folder: String = ""
  ): Iterator[(String, WorkspaceEntry, Long)] =
    val seqs = view.pathChangesUnder(id, folder).buffered
    view
      .entriesUnder(id, folder)
      .filter((p, _) => matches(p))
      .map { (p, e) =>
        while seqs.hasNext && seqs.head._1 < p do
          seqs.next()
        val v = seqs.headOption.filter(_._1 == p).map(_._2).getOrElse(0L)
        (p, e, v)
      }

  /**
    * The folder (ending in `/`, or `""`) that holds every path [[glob]] of `pattern` matches: the
    * pattern's part before its first wildcard, up to its last `/`
    */
  def globFolder(pattern: String): String =
    val literal = pattern.takeWhile(c => c != '*' && c != '?')
    literal.substring(0, literal.lastIndexOf('/') + 1)

  /**
    * A matcher of logical paths for a glob: `*` and `?` match within one path segment, and `**`
    * matches any number of segments. A pattern ending in `/` matches every path under that folder
    */
  def glob(pattern: String): String => Boolean =
    val p =
      if pattern.endsWith("/") then
        s"${pattern}**"
      else
        pattern
    val re = StringBuilder()
    var i  = 0
    while i < p.length do
      p(i) match
        case '*' if p.startsWith("**/", i) =>
          re ++= "(?:.*/)?"
          i += 3
        case '*' if p.startsWith("**", i) =>
          re ++= ".*"
          i += 2
        case '*' =>
          re ++= "[^/]*"
          i += 1
        case '?' =>
          re ++= "[^/]"
          i += 1
        case _ =>
          // By code point: a quoted half of a surrogate pair matches nothing
          val c = p.substring(i, i + Character.charCount(p.codePointAt(i)))
          re ++= java.util.regex.Pattern.quote(c)
          i += c.length
    val compiled = re.result().r
    path => compiled.matches(path)

  private val contentTypes: Map[String, String] = Map(
    "md"       -> "text/markdown",
    "markdown" -> "text/markdown",
    "txt"      -> "text/plain",
    "log"      -> "text/plain",
    "wv"       -> "text/plain",
    "sql"      -> "text/plain",
    "csv"      -> "text/csv",
    "tsv"      -> "text/tab-separated-values",
    "json"     -> "application/json",
    "jsonl"    -> "application/jsonl",
    "ndjson"   -> "application/jsonl",
    "yaml"     -> "application/yaml",
    "yml"      -> "application/yaml",
    "html"     -> "text/html",
    "htm"      -> "text/html",
    "css"      -> "text/css",
    "js"       -> "text/javascript",
    "xml"      -> "application/xml",
    "svg"      -> "image/svg+xml",
    "png"      -> "image/png",
    "jpg"      -> "image/jpeg",
    "jpeg"     -> "image/jpeg",
    "gif"      -> "image/gif",
    "webp"     -> "image/webp",
    "pdf"      -> "application/pdf",
    "parquet"  -> "application/vnd.apache.parquet",
    "zip"      -> "application/zip",
    "gz"       -> "application/gzip"
  )

  /** The extension of a path's last segment, lower case, if any */
  def extensionOf(path: String): Option[String] =
    val name = path.substring(path.lastIndexOf('/') + 1)
    name.lastIndexOf('.') match
      case i if i > 0 && i < name.length - 1 =>
        Some(name.substring(i + 1).toLowerCase)
      case _ =>
        None

  /** The content type of a path, from its extension */
  def contentTypeOf(path: String): Option[String] = extensionOf(path).flatMap(contentTypes.get)

  /** A file to put: its bytes at a logical path */
  case class Upload(
      path: String,
      bytes: Array[Byte],
      contentType: Option[String] = None,
      mode: String = WorkspaceEntry.FileMode,
      metadata: Seq[(String, String)] = Seq.empty
  )

  /** Files smaller than this are packed with the others of their commit */
  val PackThreshold: Long = 256L * 1024

  /** The most bytes a pack object holds */
  val PackMaxBytes: Long = 64L * 1024 * 1024

  /** The most live bytes one repack commit reads and rewrites */
  val RepackBatchBytes: Long = 256L * 1024 * 1024

  /**
    * The bytes of an entry, read from its object in `storage` (only its range when packed) and
    * checked against the entry's CRC32 and size
    */
  def readEntry(storage: LogStorage, e: WorkspaceEntry): Array[Byte] =
    val bytes =
      e.offset match
        case Some(_) if e.bytes == 0 =>
          // A zero-length range isn't a valid ranged GET
          Array.emptyByteArray
        case Some(off) =>
          storage.readRange(e.objectPath, off, e.bytes).getOrElse(throw missing(e))
        case None =>
          storage.read(e.objectPath).getOrElse(throw missing(e))
    checked(e, bytes, 0L)

  /**
    * The bytes of each entry, as [[readEntry]] reads them. Entries of one object are read with one
    * ranged read of the span they cover when they fill at least half of it (a working copy fetches
    * packs, not files), and one range each otherwise
    */
  def readEntries(
      storage: LogStorage,
      entries: Seq[WorkspaceEntry]
  ): Map[WorkspaceEntry, Array[Byte]] =
    entries
      .distinct
      .groupBy(_.objectPath)
      .toSeq
      .flatMap {
        case (_, Seq(e)) =>
          Seq(e -> readEntry(storage, e))
        case (path, es) if es.forall(_.offset.isDefined) =>
          val start  = es.map(_.offset.get).min
          val end    = es.map(e => e.offset.get + e.bytes).max
          val wanted = es.distinctBy(e => (e.offset, e.bytes)).map(_.bytes).sum
          if wanted * 2 >= end - start then
            val span = storage.readRange(path, start, end - start).getOrElse(throw missing(es.head))
            es.map(e => e -> checked(e, span, e.offset.get - start))
          else
            es.map(e => e -> readEntry(storage, e))
        case (path, es) =>
          // Copies of one whole object
          val obj = storage.read(path).getOrElse(throw missing(es.head))
          es.map(e => e -> checked(e, obj, e.offset.getOrElse(0L)))
      }
      .toMap

  private def missing(e: WorkspaceEntry) = StatusCode
    .FILE_NOT_FOUND
    .newException(s"Workspace object not found: ${e.objectPath}")

  // The entry's bytes at `off` of `obj`, checked against its size and CRC32
  private def checked(e: WorkspaceEntry, obj: Array[Byte], off: Long): Array[Byte] =
    if off < 0 || off + e.bytes > obj.length then
      throw StatusCode
        .UNEXPECTED_STATE
        .newException(s"Workspace object ${e.objectPath} is shorter than its entry")
    val bytes =
      if off == 0 && e.bytes == obj.length then
        obj
      else
        java.util.Arrays.copyOfRange(obj, off.toInt, (off + e.bytes).toInt)
    if LogFiles.checksum(bytes) != e.crc32 then
      throw StatusCode
        .UNEXPECTED_STATE
        .newException(s"The CRC32 of workspace object ${e.objectPath} doesn't match its entry")
    bytes

  /**
    * What a repack did: its version (None: nothing to repack), the objects it emptied, the entries
    * it moved, and the bytes of those objects before and of the moved entries after
    */
  case class RepackResult(
      version: Option[Long],
      objects: Int,
      entries: Int,
      bytesBefore: Long,
      bytesAfter: Long
  ):
    def toJSON: String =
      JSON
        .JSONObject(
          Seq(
            "version"      -> version.fold[JSON.JSONValue](JSON.JSONNull())(JSON.JSONLong(_)),
            "objects"      -> JSON.JSONLong(objects),
            "entries"      -> JSON.JSONLong(entries),
            "bytes_before" -> JSON.JSONLong(bytesBefore),
            "bytes_after"  -> JSON.JSONLong(bytesAfter)
          )
        )
        .toJSON

  /** What a put did: the version it committed (None: nothing changed), and the paths it wrote */
  case class PutResult(version: Option[Long], written: Seq[String], unchanged: Seq[String])

  /**
    * `system.workspace_log` of `view`: one row per changeset and workspace it changed, newest
    * first, for the changesets `catalog` still keeps. `name` names a workspace by id; with `only`,
    * the commits of that workspace, without the workspace column; with `path`, only the changesets
    * that changed that file or a file under that folder (`.`, `/`, or empty: all)
    */
  def logTable(
      catalog: LogCatalog,
      view: CatalogView,
      as: String,
      name: LogId => String,
      only: Option[LogId] = None,
      path: Option[String] = None
  ): MemTable =
    val prefix = path
      .map(_.stripPrefix("./").stripPrefix("/").stripSuffix("/"))
      .filter(p => p.nonEmpty && p != ".")
    val first                                  = LogChangesets.firstKept(catalog, view)
    val changes: Seq[(LogId, Seq[PathChange])] =
      prefix match
        case Some(p) =>
          val ids = only.map(Seq(_)).getOrElse(view.workspaces.map(_._1).toSeq)
          ids.map(id => id -> changesAt(catalog, id, view.pathChangeSeqs(id, p, first - 1).toSeq))
        case None =>
          val start      = catalog.at(first - 1)
          val changesets = LogChangesets.read(catalog, first - 1, view.seq)
          changesets
            .flatMap(_.operations)
            .collect {
              case PutFiles(w, _) =>
                w
              case DeleteFiles(w, _) =>
                w
            }
            .distinct
            .filter(id => only.forall(_ == id))
            .map(id => id -> txChanges(start, id, changesets))
    val rows = changes.flatMap { (id, cs) =>
      cs.groupBy(c => (c.changeset.get.seq, c.changeset.get.ordinal))
        .values
        .filter(cs =>
          prefix.forall(p => cs.exists(c => c.path == p || c.path.startsWith(s"${p}/")))
        )
        .map { cs =>
          val c     = cs.head.changeset.get
          val kinds = cs.groupBy(_.kind).view.mapValues(_.size.toLong).toMap
          Seq(
            name(id),
            c.seq,
            c.ordinal.toLong,
            c.tx.txId,
            c.tx.author,
            c.batch.timeMillis * 1000L,
            c.message.orNull,
            kinds.getOrElse("add", 0L),
            kinds.getOrElse("modify", 0L),
            kinds.getOrElse("delete", 0L),
            cs.map(_.path)
          )
        }
    }
    val sorted        = rows.sortBy(r => (-r(1).asInstanceOf[Long], -r(2).asInstanceOf[Long]))
    val (schema, out) =
      if only.isDefined then
        (Schema(logSchema.fields.tail), sorted.map(_.tail))
      else
        (logSchema, sorted)
    MemTable(as, schema, Seq(LogSystemTables.batchOf(schema, out)), Nil)

  end logTable

  /**
    * The local files of a put of `source` to `target`, each with its workspace path: a file goes to
    * `target`, or under a target folder (ending in `/`, or empty) by its name; a folder's files and
    * a glob's matches keep their paths below the folder (the glob's part before its first wildcard)
    * under `target`. `resolve` makes a relative local path absolute
    */
  def localUploads(
      source: String,
      target: String,
      resolve: String => String = identity
  ): Seq[Upload] =
    if source.contains("://") then
      throw StatusCode.NOT_IMPLEMENTED.newException(s"put reads local files, not ${source}")
    def under(rel: String): String =
      if target.isEmpty || target.endsWith("/") then
        s"${target}${rel}"
      else
        s"${target}/${rel}"
    def filesUnder(
        dir: IOPath,
        matches: String => Boolean,
        maxDepth: Option[Int] = None
    ): Seq[Upload] = FileSystem
      .list(dir, ListOptions(recursive = true, maxDepth = maxDepth))
      .filter(FileSystem.isFile)
      .map(f => (f.relativeTo(dir).posixPath, f))
      .filter((rel, _) => matches(rel))
      .sortBy(_._1)
      .map((rel, f) => Upload(under(rel), FileSystem.readBytes(f)))
    val files =
      if source.exists(c => c == '*' || c == '?') then
        val folder  = globFolder(source)
        val pattern = source.substring(folder.length)
        val dir     =
          if folder.isEmpty then
            "."
          else
            folder
        // Without `**`, a match has as many segments as the pattern
        val maxDepth =
          if pattern.contains("**") || pattern.endsWith("/") then
            None
          else
            Some(pattern.split("/").length)
        filesUnder(IOPath.parse(resolve(dir)), glob(pattern), maxDepth)
      else
        val path = IOPath.parse(resolve(source))
        if FileSystem.isDirectory(path) then
          filesUnder(path, _ => true)
        else if FileSystem.isFile(path) then
          val name =
            if target.isEmpty || target.endsWith("/") then
              s"${target}${path.fileName}"
            else
              target
          Seq(Upload(name, FileSystem.readBytes(path)))
        else
          throw StatusCode.FILE_NOT_FOUND.newException(s"File not found: ${source}")
    if files.isEmpty then
      throw StatusCode.FILE_NOT_FOUND.newException(s"No file matches ${source}")
    files

  end localUploads

  /** The bytes of local file `source`, the one file a conflict resolution takes */
  def localFile(source: String, resolve: String => String = identity): Array[Byte] =
    val path = IOPath.parse(resolve(source))
    if FileSystem.isDirectory(path) then
      throw StatusCode.INVALID_ARGUMENT.newException(s"resolve takes one file, not ${source}")
    if !FileSystem.isFile(path) then
      throw StatusCode.FILE_NOT_FOUND.newException(s"File not found: ${source}")
    FileSystem.readBytes(path)

  /** The option that names a kind of workspace when it is created */
  val TemplateOption = "template"

  /**
    * The properties of each kind of workspace: `source` keeps a repository's history forever
    * (`retention.days = inf`), with work arriving on `main` only through merges; `cache` (a cache
    * drive: build outputs, downloaded packages) keeps only its latest version, so expiry deletes
    * replaced files whatever the database's retention
    */
  val templateProperties: Map[String, Map[String, String]] = Map(
    "source" ->
      Map(
        LogMerges.MainCommitsProperty -> LogMerges.MergesOnly,
        RetentionPolicy.DaysProperty  -> RetentionPolicy.Forever
      ),
    "cache" -> Map(RetentionPolicy.DaysProperty -> "0", RetentionPolicy.VersionsProperty -> "1")
  )

  /** `options` with `template` replaced by its properties; options given too take precedence */
  def withTemplate(options: Map[String, String]): Map[String, String] =
    options.get(TemplateOption) match
      case None =>
        options
      case Some(t) =>
        val props = templateProperties.getOrElse(
          t.toLowerCase,
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"Unknown workspace template '${t}': use ${templateProperties
                  .keys
                  .toSeq
                  .sorted
                  .mkString(", ")}"
            )
        )
        props ++ options.removed(TemplateOption)

  /** Fails unless `path` is a logical path a workspace can hold, or a folder of one */
  def checkPath(path: String, folder: Boolean = false): Unit =
    val p =
      if folder && path.endsWith("/") then
        path.stripSuffix("/")
      else
        path
    val bad = CatalogSemantics.checkLogicalPath(p).isDefined
    if bad && !(folder && path == "/") then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Invalid workspace path: '${path}'")

  /**
    * Fails unless a user may put a file at `path`. A path that working copies leave out can still
    * be deleted, or imported from git, whose repository would lose the file otherwise
    */
  def checkNewPath(path: String): Unit =
    checkPath(path)
    if WorkingCopy.isReserved(path) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Invalid workspace path: '${path}'. A folder can't hold it: .git and .wvlet hold the " +
            "settings of tools, and a backslash or a drive name leads to another folder"
        )

  /**
    * The operations of a commit that deletes `deletes` from workspace `w` and puts `puts`. The
    * deletes come first, since an operation sees the ones before it: a file may take the name of a
    * folder that the same commit deletes, and a folder that of a file
    */
  def fileOps(w: LogId, puts: Seq[(String, WorkspaceEntry)], deletes: Seq[String]): Seq[CatalogOp] =
    Option.when(deletes.nonEmpty)(CatalogOp.DeleteFiles(w, deletes)).toSeq ++
      Option.when(puts.nonEmpty)(CatalogOp.PutFiles(w, puts))

end LogWorkspaces
