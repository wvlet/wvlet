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

import wvlet.lang.lstore.JsonRecord
import wvlet.lang.BuildInfo
import wvlet.lang.api.StatusCode
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogTransaction
import wvlet.uni.json.JSON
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
  def isValidName(name: String): Boolean =
    name.nonEmpty && name.forall(c => c.isLetterOrDigit && c < 128 || c == '_')

end LogFeature

/**
  * The protocol of a database (`design/lstore-format.md`): its `id`, the `format` of its files, and
  * the features it uses beyond that format, each with the wvlet version that added it, which a
  * build that lacks the feature names as the one to upgrade to. `revision` is the number of its
  * record `protocol/<revision>.json`, 1 at creation
  */
case class LogProtocol(
    id: String,
    format: Int = LogProtocol.Format,
    readerFeatures: Map[String, String] = Map.empty,
    writerFeatures: Map[String, String] = Map.empty,
    revision: Long = 1
):
  def features: Set[LogFeature] =
    readerFeatures.keySet.map(LogFeature(_, true)) ++
      writerFeatures.keySet.map(LogFeature(_, false))

  /** Whether every feature of `fs` is listed */
  def lists(fs: Set[LogFeature]): Boolean = fs.subsetOf(features)

  /** This protocol with `fs` added by wvlet version `build`, at the next revision */
  def withFeatures(fs: Set[LogFeature], build: String = BuildInfo.version): LogProtocol =
    def added(reader: Boolean) = fs.filter(_.reader == reader).map(_.name -> build).toMap
    // The build that added a feature first stays
    copy(
      readerFeatures = added(true) ++ readerFeatures,
      writerFeatures = added(false) ++ writerFeatures,
      revision = revision + 1
    )

  def encode: Array[Byte] =
    def builds(fs: Map[String, String]) = JSONObject(
      fs.toSeq.sorted.map((f, v) => f -> JSONString(v))
    )
    JSONObject(
      Seq(
        "id"              -> JSONString(id),
        "format"          -> JSONLong(format),
        "reader_features" -> builds(readerFeatures),
        "writer_features" -> builds(writerFeatures)
      )
    ).toJSON.getBytes(StandardCharsets.UTF_8)

end LogProtocol

object LogProtocol:
  /** The format of the database files this build reads and writes */
  val Format = 1

  val folder = "protocol/"

  /** The record of revision `revision`, put if absent, so that protocol changes are ordered */
  def path(revision: Long): String = f"${folder}${revision}%020d.json"

  /** The `reads` key under which a transaction records the revision it was checked under */
  val readsKey = "protocol"

  /** The revision `tx` was checked under; a transaction of revision 1 doesn't record it */
  def revisionOf(tx: LogTransaction): Long = tx.reads.getOrElse(readsKey, 1L)

  /**
    * What a build supports: the features it knows, the features a transaction needs, and its wvlet
    * version, recorded for the features it adds
    */
  case class Support(
      known: Set[LogFeature] = Set.empty,
      requiredBy: LogTransaction => Set[LogFeature] = _ => Set.empty,
      build: String = BuildInfo.version
  ):
    // The features of `used` this build doesn't know, and the wvlet version to upgrade to
    private def unknown(used: Map[String, String], reader: Boolean): Option[String] =
      val fs = used.filterNot((f, _) => known.contains(LogFeature(f, reader))).toSeq.sorted
      Option.when(fs.nonEmpty) {
        val kind =
          if reader then
            "reader"
          else
            "writer"
        val them =
          if fs.size == 1 then
            "it"
          else
            "them"
        s"it uses ${kind} features this build doesn't know: ${fs
            .map(_._1)
            .mkString(", ")}; upgrade to wvlet ${fs
            .map(_._2)
            .max(using LogProtocol.versionOrder)} or later, which added ${them}"
      }

    /** Why this build can't read a database of protocol `p`, if it can't */
    def cannotRead(p: LogProtocol): Option[String] = unknown(p.readerFeatures, reader = true)

    /** Why this build can't commit to a database of protocol `p`, if it can't */
    def cannotWrite(p: LogProtocol): Option[String] = cannotRead(p).orElse(
      unknown(p.writerFeatures, reader = false)
    )

  end Support

  /**
    * A database whose truncated log depends on a root of format 3, which older builds skip: they
    * would find neither the root nor the batches before it
    */
  val ColumnarRoots: LogFeature = LogFeature("columnar_roots", reader = true)

  /** A database whose log holds a `TransactionMetadata`, an operation older builds reject */
  val TransactionMetadata: LogFeature = LogFeature("transaction_metadata", reader = true)

  /** A database with a list, struct, or map column, whose type older builds can't read */
  val NestedColumns: LogFeature = LogFeature("nested_columns", reader = true)

  /** A database with an MPC1 data file outside it, which older builds can't read */
  val DataFileMpc1: LogFeature = LogFeature("data_file_mpc1", reader = true)

  /**
    * A database with an OLTP mirror whose version has a history mark ([[OltpMirror.markProperty]]).
    * Older builds would move the version and leave the mark
    */
  val OltpMirrorMarks: LogFeature = LogFeature("oltp_mirror_marks", reader = false)

  /** What this build supports */
  val current: Support = Support(
    known = Set(ColumnarRoots, TransactionMetadata, NestedColumns, DataFileMpc1, OltpMirrorMarks),
    requiredBy =
      tx =>
        Set(
          TransactionMetadata -> CatalogCodec.isMetadata,
          NestedColumns       -> CatalogCodec.hasNestedColumn,
          DataFileMpc1        -> CatalogCodec.addsMpc1File,
          OltpMirrorMarks     -> CatalogCodec.setsMirrorMark
        ).collect {
          case (feature, needs) if tx.operations.exists(needs) =>
            feature
        }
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

  def decode(bytes: Array[Byte], revision: Long): LogProtocol =
    val text               = String(bytes, StandardCharsets.UTF_8)
    def invalid(): Nothing =
      throw StatusCode.UNSUPPORTED_LOG_FORMAT.newException(s"Invalid ${path(revision)}: ${text}")
    def builds(v: Option[JSON.JSONValue]): Map[String, String] =
      v match
        case Some(JSONObject(entries)) =>
          entries
            .map {
              case (f, JSONString(v)) if LogFeature.isValidName(f) =>
                f -> v
              case _ =>
                invalid()
            }
            .toMap
        case _ =>
          invalid()
    JsonRecord.parse(path(revision), text) match
      case JSONObject(entries) =>
        val m = entries.toMap
        (m.get("id"), m.get("format")) match
          case (_, Some(JSONLong(format))) if format != Format =>
            throw StatusCode
              .UNSUPPORTED_LOG_FORMAT
              .newException(
                s"L-Store format ${format} isn't supported (this build reads format ${Format})"
              )
          case (Some(JSONString(id)), Some(_: JSONLong)) if LogFeature.isValidName(id) =>
            LogProtocol(
              id,
              Format,
              builds(m.get("reader_features")),
              builds(m.get("writer_features")),
              revision
            )
          case _ =>
            invalid()
      case _ =>
        invalid()

  end decode

  /** Writes revision 1 of a new database; false when `storage` holds a database already */
  def create(storage: LogStorage, id: String): Boolean = storage.putIfAbsent(
    path(1),
    LogProtocol(id).encode
  )

  /** Whether `storage` holds a database */
  def exists(storage: LogStorage): Boolean = storage.read(path(1)).isDefined

  /**
    * The protocol of the database in `storage`: its latest record, found by reading revisions 1, 2,
    * ... by name until one is missing, without listing
    */
  def read(storage: LogStorage): LogProtocol = Iterator
    .from(1)
    .map(r => storage.read(path(r)).map(decode(_, r)))
    .takeWhile(_.isDefined)
    .flatten
    .foldLeft(Option.empty[LogProtocol])((_, p) => Some(p))
    .getOrElse(throw StatusCode.CATALOG_NOT_FOUND.newException("No catalog at this location"))

  /**
    * Adds `fs` to the protocol of `storage` and returns the new protocol: a put-if-absent record of
    * the next revision. A lost put reads the winner and tries again on top of it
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
        if storage.putIfAbsent(path(next.revision), next.encode) then
          added = Some(next)
        else
          p = read(storage)
    added.get

  end addFeatures

end LogProtocol
