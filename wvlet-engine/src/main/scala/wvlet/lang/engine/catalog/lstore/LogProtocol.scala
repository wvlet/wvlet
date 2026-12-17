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

import wvlet.lang.BuildInfo
import wvlet.lang.api.StatusCode
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogTransaction
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONLong
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString

import java.nio.charset.StandardCharsets

/**
  * A format feature of a database. A reader feature is needed to open the database (it adds
  * operation tags or fields that older builds reject); a writer feature only to commit to it
  */
case class LogFeature(name: String, reader: Boolean):
  require(LogFeature.isValidName(name), s"Invalid feature name: ${name}")

object LogFeature:
  /** The `RestoreTable` operation (tag 12) of `restore table` */
  val RestoreTable: LogFeature = LogFeature("restore_table", reader = true)

  /**
    * Schemas inside a database: operations `CreateSchema`, `DropSchema`, and `RenameSchema` (tags
    * 15–17), and the schema field of `CreateTable`, `RenameTable`, `CloneTable`, and `RestoreTable`
    */
  val Schemas: LogFeature = LogFeature("schemas", reader = true)

  /**
    * A table's files may hold the columns of an older schema version (a metadata-only schema
    * change), which readers map to the table's columns by column id (`design/lstore-format.md`)
    */
  val ColumnIds: LogFeature = LogFeature("column_ids", reader = true)

  /**
    * Data files whose footer key `wvlet.lstore.field_id_base` is 1 carry each column as Parquet
    * `field_id` column id + 1 (Iceberg readers reject field id 0). Builds before it read such a
    * file by field id as column id, so every commit that adds files needs it
    */
  val FieldIdBase: LogFeature = LogFeature("field_id_base", reader = true)

  /** The `RewriteFiles` operation (tag 13) of `call rewrite_files()` */
  val RewriteFiles: LogFeature = LogFeature("rewrite_files", reader = true)

  /**
    * The `SetHorizon` operation (tag 14), after which log batches below the horizon may be deleted:
    * a build without it would read the rest of the log as the whole history
    */
  val LogTruncation: LogFeature = LogFeature("log_truncation", reader = true)

  /**
    * The commit rule of tables mirrored from an OLTP source ([[OltpMirror]]): only commits that
    * record the source's version in `reads` write them, and a mirror's version never moves back
    */
  val OltpMirror: LogFeature = LogFeature("oltp_mirror", reader = false)

  /**
    * Equality delete files: the `AddDeletes` operation (tag 18), whose files hide rows of older
    * data files, and the `since` field of `RewriteFiles` (`design/lstore-format.md`, Delete files)
    */
  val DeleteFiles: LogFeature = LogFeature("delete_files", reader = true)

  /**
    * Workspaces: operations `CreateWorkspace`, `PutFiles`, `DeleteFiles`, and `CommitMessage` (tags
    * 19–22) and conditions `NoPathChangeSince` and `ReusesObjects` (tags 3–4)
    */
  val Workspaces: LogFeature = LogFeature("workspaces", reader = true)

  /**
    * Merges of branches: the `MergeFrom` operation (tag 23), and the commit rule of a workspace's
    * `workspace.main_commits` property
    */
  val MergeFrom: LogFeature = LogFeature("merge_from", reader = true)

  def isValidName(name: String): Boolean =
    name.nonEmpty && name.forall(c => c.isLetterOrDigit && c < 128 || c == '_')

end LogFeature

/**
  * The protocol of a database, in `catalog.json` (`design/lstore-format.md`). `revision` counts the
  * changes of the protocol; the `catalog.json` written at creation is revision 0. `featureBuilds`
  * maps a feature to the wvlet version that added it, which a build that lacks the feature names as
  * the one to upgrade to
  */
case class LogProtocol(
    id: String,
    minReaderVersion: Int = 1,
    minWriterVersion: Int = 1,
    readerFeatures: Seq[String] = Nil,
    writerFeatures: Seq[String] = Nil,
    revision: Long = 0,
    featureBuilds: Map[String, String] = Map.empty
):
  def features: Seq[LogFeature] =
    readerFeatures.map(LogFeature(_, true)) ++ writerFeatures.map(LogFeature(_, false))

  /** Whether every feature of `fs` is listed */
  def lists(fs: Set[LogFeature]): Boolean = fs.forall(f =>
    if f.reader then
      readerFeatures.contains(f.name)
    else
      writerFeatures.contains(f.name)
  )

  /** This protocol with `fs` added by wvlet version `build`, at the next revision */
  def withFeatures(fs: Set[LogFeature], build: String = BuildInfo.version): LogProtocol =
    val added = fs
      .map(_.name)
      .filterNot(n => readerFeatures.contains(n) || writerFeatures.contains(n))
    copy(
      readerFeatures = (readerFeatures ++ fs.filter(_.reader).map(_.name)).distinct.sorted,
      writerFeatures = (writerFeatures ++ fs.filterNot(_.reader).map(_.name)).distinct.sorted,
      revision = revision + 1,
      featureBuilds = featureBuilds ++ added.map(_ -> build)
    )

  def encode: Array[Byte] =
    def names(ns: Seq[String]) = ns.map(n => s"\"${n}\"").mkString("[", ",", "]")
    // Older builds ignore keys they don't know
    val builds =
      if featureBuilds.isEmpty then
        ""
      else
        featureBuilds
          .toSeq
          .sorted
          .map((f, v) => s""""${f}":${JSONString(v).toJSON}""")
          .mkString(""","featureBuilds":{""", ",", "}")
    // Builds before the protocol read only `id` and `format`, and open format 1 alone
    val format =
      if features.isEmpty then
        1
      else
        2
    val json =
      s"""{"id":"${id}","format":${format},"minReaderVersion":${minReaderVersion},""" +
        s""""minWriterVersion":${minWriterVersion},"readerFeatures":${names(readerFeatures)},""" +
        s""""writerFeatures":${names(writerFeatures)},"revision":${revision}""" + builds + "}"
    json.getBytes(StandardCharsets.UTF_8)

end LogProtocol

object LogProtocol:
  val path = "catalog.json"

  /** The put-if-absent claims that order protocol changes: `catalog/<revision>.json` */
  val claimPrefix = "catalog/"

  def claimPath(revision: Long): String = f"${claimPrefix}${revision}%020d.json"

  /**
    * What a build supports: the highest reader and writer versions, the features it knows, the
    * features a transaction needs, and its wvlet version, recorded for the features it adds
    */
  case class Support(
      readerVersion: Int = 1,
      writerVersion: Int = 1,
      known: Set[LogFeature] = Set.empty,
      requiredBy: LogTransaction => Set[LogFeature] = _ => Set.empty,
      build: String = BuildInfo.version
  ):
    private def unknown(p: LogProtocol, reader: Boolean): Seq[String] = p
      .features
      .filter(f => f.reader == reader && !known.contains(f))
      .map(_.name)

    // The features `fs` and the wvlet version to upgrade to, when `p` records one for each
    private def unknownFeatures(p: LogProtocol, fs: Seq[String], kind: String): String =
      val builds  = fs.flatMap(p.featureBuilds.get)
      val upgrade =
        if builds.size == fs.size then
          s"; upgrade to wvlet ${builds.max(using
              LogProtocol.versionOrder
            )} or later, which added ${
              if fs.size == 1 then
                "it"
              else
                "them"
            }"
        else
          "; upgrade wvlet to a release that supports them"
      s"it uses ${kind} features this build doesn't know: ${fs.mkString(", ")}${upgrade}"

    /** Why this build can't read a database of protocol `p`, if it can't */
    def cannotRead(p: LogProtocol): Option[String] =
      if p.minReaderVersion > readerVersion then
        Some(s"it needs reader version ${p.minReaderVersion} (this build reads ${readerVersion})")
      else
        val fs = unknown(p, reader = true)
        Option.when(fs.nonEmpty)(unknownFeatures(p, fs, "reader"))

    /** Why this build can't commit to a database of protocol `p`, if it can't */
    def cannotWrite(p: LogProtocol): Option[String] = cannotRead(p).orElse {
      if p.minWriterVersion > writerVersion then
        Some(s"it needs writer version ${p.minWriterVersion} (this build writes ${writerVersion})")
      else
        val fs = unknown(p, reader = false)
        Option.when(fs.nonEmpty)(unknownFeatures(p, fs, "writer"))
    }

  end Support

  /** What this build supports */
  val current: Support = Support(
    known = Set(
      LogFeature.RestoreTable,
      LogFeature.ColumnIds,
      LogFeature.FieldIdBase,
      LogFeature.RewriteFiles,
      LogFeature.LogTruncation,
      LogFeature.OltpMirror,
      LogFeature.Schemas,
      LogFeature.DeleteFiles,
      LogFeature.Workspaces,
      LogFeature.MergeFrom
    ),
    requiredBy =
      tx =>
        tx.operations.flatMap(CatalogCodec.featureOf).toSet ++ CatalogCodec.requiredFeatures(tx) ++
          Set(LogFeature.FieldIdBase).filter(_ => tx.operations.exists(CatalogCodec.addsFiles)) ++
          Set(LogFeature.OltpMirror).filter(_ => OltpMirror.recordsSource(tx))
  )

  /**
    * Orders wvlet versions such as `2026.12.1` or `2026.12.1-3-abcdef-SNAPSHOT` by their numeric
    * parts, then by text
    */
  val versionOrder: Ordering[String] =
    given Ordering[Seq[Long]] = Ordering.Implicits.seqOrdering
    Ordering.by[String, Seq[Long]](numericParts).orElse(Ordering.String)

  private def numericParts(v: String): Seq[Long] =
    v.takeWhile(c => c.isDigit || c == '.').split('.').filter(_.nonEmpty).map(_.toLong).toSeq

  def decode(bytes: Array[Byte]): LogProtocol =
    val text               = String(bytes, StandardCharsets.UTF_8)
    def invalid(): Nothing =
      throw StatusCode.UNSUPPORTED_LOG_FORMAT.newException(s"Invalid ${path}: ${text}")
    def names(v: JSON.JSONValue): Seq[String] =
      v match
        case JSONArray(vs) =>
          vs.map {
              case JSONString(s) if LogFeature.isValidName(s) =>
                s
              case _ =>
                invalid()
            }
            .toSeq
        case _ =>
          invalid()
    val m =
      JSON.parse(text) match
        case JSONObject(entries) =>
          entries.toMap
        case _ =>
          invalid()
    def int(key: String): Long =
      m.get(key) match
        case Some(JSONLong(v)) =>
          v
        case _ =>
          invalid()
    val id =
      m.get("id") match
        case Some(JSONString(s)) if LogFeature.isValidName(s) =>
          s
        case _ =>
          invalid()
    val builds =
      m.get("featureBuilds") match
        case None =>
          Map.empty[String, String]
        case Some(JSONObject(entries)) =>
          // Informational only: skip what this build can't read rather than refuse the database
          entries
            .collect {
              case (f, JSONString(v)) if LogFeature.isValidName(f) =>
                f -> v
            }
            .toMap
        case _ =>
          Map.empty[String, String]
    if m.contains("minReaderVersion") then
      LogProtocol(
        id,
        int("minReaderVersion").toInt,
        int("minWriterVersion").toInt,
        names(m.getOrElse("readerFeatures", invalid())),
        names(m.getOrElse("writerFeatures", invalid())),
        int("revision"),
        builds
      )
    else if int("format") == 1 then
      // Written before the protocol: version 1, no features
      LogProtocol(id)
    else
      throw StatusCode
        .UNSUPPORTED_LOG_FORMAT
        .newException(s"Catalog format ${int("format")} isn't supported (expected 1)")

  end decode

  /** Writes revision 0 of a new database; false when `storage` holds a database already */
  def create(storage: LogStorage, id: String): Boolean = storage.putIfAbsent(
    path,
    LogProtocol(id).encode
  )

  /**
    * The protocol of the database in `storage`: `catalog.json`, or a newer claim whose replace of
    * `catalog.json` hasn't finished. Reading never writes
    */
  def read(storage: LogStorage): LogProtocol =
    val bytes = storage
      .read(path)
      .getOrElse(throw StatusCode.CATALOG_NOT_FOUND.newException("No catalog at this location"))
    val base = decode(bytes)
    latestClaim(storage, base.revision).getOrElse(base)

  // Claims are numbered one after another from catalog.json's revision, so the latest is found by
  // reading the next ones by name, without listing
  private def latestClaim(storage: LogStorage, after: Long): Option[LogProtocol] =
    Iterator
      .iterate(after + 1)(_ + 1)
      .map(r => storage.read(claimPath(r)))
      .takeWhile(_.isDefined)
      .map(b => decode(b.get))
      .toSeq
      .lastOption

  /**
    * Makes `catalog.json` hold `p` when a claim got ahead of it, so builds before the protocol see
    * the `format` that fences them before any commit uses the claimed features
    */
  def finish(storage: LogStorage, p: LogProtocol): Unit =
    val onDisk = storage.read(path).map(decode)
    if onDisk.forall(_.revision < p.revision) then
      storage.put(path, p.encode)

  /**
    * Adds `fs` to the protocol of `storage` and returns the new protocol: a put-if-absent claim of
    * the next revision, the compare-and-swap, then a replace of `catalog.json`. A lost claim reads
    * the winner and tries again on top of it
    */
  def addFeatures(storage: LogStorage, fs: Set[LogFeature], support: Support): LogProtocol =
    val unknown = fs.diff(support.known)
    if unknown.nonEmpty then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Unknown features: ${unknown.map(_.name).toSeq.sorted.mkString(", ")}")
    var p     = read(storage)
    var added = Option.empty[LogProtocol]
    while added.isEmpty do
      support
        .cannotWrite(p)
        .foreach(reason =>
          throw StatusCode
            .UNSUPPORTED_LOG_FORMAT
            .newException(s"This build can't write the database: ${reason}")
        )
      if p.lists(fs) then
        added = Some(p)
      else
        val next = p.withFeatures(fs, support.build)
        if storage.putIfAbsent(claimPath(next.revision), next.encode) then
          added = Some(next)
        else
          p = read(storage)
    finish(storage, added.get)
    added.get

  end addFeatures

end LogProtocol
