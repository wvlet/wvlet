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
import wvlet.lang.lstore.LogBranches
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogValue
import wvlet.lang.lstore.LogValue.*
import wvlet.uni.io.IOPath
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONBoolean
import wvlet.uni.json.JSON.JSONLong
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue

import java.nio.charset.StandardCharsets
import scala.util.control.NonFatal

/** The result of `call export_iceberg()`: the exported table, its folder, version, and contents */
case class IcebergExportResult(
    table: String,
    path: String,
    version: Long,
    metadata: String,
    files: Int,
    rows: Long,
    follow: Boolean
):
  /** The content of `call export_iceberg()` */
  def toJSON: String =
    JSONObject(
      Seq(
        "table"    -> JSONString(table),
        "path"     -> JSONString(path),
        "version"  -> JSONLong(version),
        "metadata" -> JSONString(metadata),
        "files"    -> JSONLong(files),
        "rows"     -> JSONLong(rows),
        "follow"   -> JSONBoolean(follow)
      )
    ).toJSON

  override def toString: String =
    s"Exported ${table} at version ${version} to ${path} (${files} files, ${rows} rows)"

/**
  * A read-only Iceberg v2 view of an L-Store table at a version, under `iceberg/<table>/` of the
  * database: `metadata/v<N>.metadata.json`, a manifest list, and one manifest naming the version's
  * data files by absolute path. No data is copied; field ids are the catalog's column ids, which
  * L-Store writes as Parquet `field_id`s.
  *
  * `export.json` records the table, version, whether the export follows the latest version, and the
  * data file paths: expiry and garbage collection keep those files until the export is replaced or
  * dropped ([[exportedPaths]]).
  */
object IcebergExport:
  val Folder = "iceberg/"

  private val ExportFile  = "export.json"
  private val DecimalType = """decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)""".r
  private val MetadataDir = "metadata/"
  private val VersionHint = "metadata/version-hint.text"

  /** The export folder of table `name` */
  def folderOf(name: String): String = s"${Folder}${name.toLowerCase}/"

  /** Iceberg's type for an L-Store column type, if it maps exactly */
  def icebergType(dataType: String): Option[String] =
    dataType.toLowerCase match
      case "boolean" =>
        Some("boolean")
      case "int" | "integer" =>
        Some("int")
      case "long" | "bigint" =>
        Some("long")
      case "double" | "float" | "real" =>
        Some("double")
      case "string" | "varchar" =>
        Some("string")
      case "date" =>
        Some("date")
      case "timestamp" =>
        Some("timestamp")
      case "timestamptz" =>
        Some("timestamptz")
      case DecimalType(p, s) =>
        Some(s"decimal(${p}, ${s})")
      case _ =>
        None

  /**
    * Writes the export of table `name` of catalog `c` at `version` (the latest when None). `root`
    * is the database's folder, which the metadata names the data files under. `follow` marks an
    * export of the latest version to be refreshed after writes. `into` names the export's folder,
    * which keeps the table's name at its first export across renames
    */
  def write(
      c: LogCatalog,
      root: String,
      name: String,
      version: Option[Long] = None,
      now: Long = System.currentTimeMillis(),
      into: Option[String] = None
  ): IcebergExportResult =
    if c.branch != LogBranches.Main then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"export_iceberg exports tables of the main branch only, not of branch ${c.branch}"
        )
    val exportName = into.getOrElse(name)
    checkName(exportName)
    val storage   = c.database
    val seq       = version.getOrElse(c.head)
    val view      = c.at(seq)
    val (id, row) = view
      .tableNamed(name)
      .getOrElse(
        throw StatusCode
          .TABLE_NOT_FOUND
          .newException(s"Table ${name} is not found at version ${seq}")
      )
    CatalogExpiry.checkRetained(c, Some(id), seq, name)
    val columns = view.schema(id)
    val types   = columns.map { (cid, col) =>
      cid ->
        icebergType(col.dataType).getOrElse(
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"Column ${col.name} of ${name} has type ${col.dataType}, which has no exact " +
                "Iceberg type"
            )
        )
    }
    val typeOf = types.toMap
    val files  = view.files(id)
    // The columns of each schema version the files were written with
    val versions = files.map(_._2.schemaVersion).distinct
    val fileCols =
      versions.map(v => v -> view.columns(id, v).map((cid, col) => cid -> col).toMap).toMap
    fileCols.foreach { (_, cols) =>
      cols.foreach { (cid, col) =>
        typeOf
          .get(cid)
          .foreach { t =>
            if !promotes(col.dataType, t) then
              throw StatusCode
                .NOT_IMPLEMENTED
                .newException(
                  s"Column ${columns.find(_._1 == cid).fold(col.name)(_._2.name)} of ${name} " +
                    s"was widened from ${col.dataType}, which Iceberg can't read as ${t}: " +
                    s"rewrite the table first (from ${name} save to ${name})"
                )
          }
      }
    }

    val dbPath = absolute(root)
    val prev   = read(storage, exportName)
    val known  = prev.fold(Set.empty[String])(_.files.toSet)
    checkFieldIds(dbPath, name, files.map(_._2).filterNot(p => known.contains(p.file.path)))
    val folder  = folderOf(exportName)
    val tableId = id.toString
    val entries = files.map { (_, p) =>
      val bytes =
        if p.file.bytes > 0 then
          p.file.bytes
        else
          storage
            .info(p.file.path)
            .map(_.size)
            .getOrElse(
              throw StatusCode
                .CORRUPTED_DATA_FILE
                .newException(s"Data file ${p.file.path} of ${name} is missing")
            )
      (p, bytes)
    }

    // Pin the files before checking the version is still retained, so an expiry pass either sees
    // the pin or has moved the floor this check reads (as expiry records floors before deleting).
    // The replaced export's files stay pinned until the new metadata is current
    val hint = storage
      .read(folder + VersionHint)
      .flatMap(b => String(b, StandardCharsets.UTF_8).trim.toIntOption)
      .getOrElse(0)
    val n            = hint.max(prev.map(_.metadataVersion).getOrElse(0)) + 1
    val metadataPath = s"${MetadataDir}v${n}.metadata.json"
    val follow       = version.isEmpty
    val state = Exported(tableId, exportName, seq, follow, n, entries.map(_._1.file.path).distinct)
    storage.put(
      folder + ExportFile,
      state.copy(files = (state.files ++ prev.fold(Seq.empty[String])(_.files)).distinct).encode
    )
    CatalogExpiry.checkRetained(c, Some(id), seq, name)

    val location     = fileUri(s"${dbPath}/${folder.stripSuffix("/")}")
    val snapshotId   = seq
    val manifestName = s"${MetadataDir}${n}-m0.avro"
    val listName     = s"${MetadataDir}snap-${snapshotId}-${n}.avro"
    val schemaId     = row.schemaVersion
    val schemaJson   = icebergSchema(schemaId, columns, typeOf)
    // Every schema version, so readers know the field ids of dropped columns that older files hold
    // and map those files by id (uni reads a file by id only when every id in it is known)
    val history = (1 until row.schemaVersion).map { v =>
      val cols = view.columns(id, v).filter((_, c) => icebergType(c.dataType).isDefined)
      icebergSchema(v, cols, cols.map((cid, c) => cid -> icebergType(c.dataType).get).toMap)
    }
    val manifest = manifestBytes(
      columns,
      typeOf,
      fileCols,
      entries,
      dbPath,
      seq,
      schemaId,
      schemaJson
    )
    storage.put(folder + manifestName, manifest)
    val rows = entries.map(_._1.file.rows).sum
    val list = manifestListBytes(
      Option.when(entries.nonEmpty)(
        (s"${location}/${manifestName}", manifest.length.toLong, entries.size, rows)
      ),
      seq
    )
    storage.put(folder + listName, list)
    val time     = CatalogExpiry.timesOf(c, seq).lastOption.map(_._2).getOrElse(now)
    val metadata = JSONObject(
      Seq(
        "format-version"       -> JSONLong(2),
        "table-uuid"           -> JSONString(uuidOf(c.id, tableId)),
        "location"             -> JSONString(location),
        "last-sequence-number" -> JSONLong(seq),
        "last-updated-ms"      -> JSONLong(now.max(time)),
        "last-column-id"       -> JSONLong(fieldId(row.nextColumnId - 1).toLong),
        "current-schema-id"    -> JSONLong(schemaId),
        "schemas"              -> JSONArray((history :+ schemaJson).map(JSON.parse).toIndexedSeq),
        "default-spec-id"      -> JSONLong(0),
        "partition-specs"   -> JSONArray(IndexedSeq(JSON.parse("""{"spec-id":0,"fields":[]}"""))),
        "last-partition-id" -> JSONLong(999),
        "default-sort-order-id" -> JSONLong(0),
        "sort-orders" -> JSONArray(IndexedSeq(JSON.parse("""{"order-id":0,"fields":[]}"""))),
        "properties"  ->
          JSONObject(
            Seq(
              "schema.name-mapping.default" -> JSONString(nameMapping(view, id, row, columns)),
              "wvlet.lstore.table"          -> JSONString(tableId),
              "wvlet.lstore.version"        -> JSONString(seq.toString)
            )
          ),
        "current-snapshot-id" -> JSONLong(snapshotId),
        "refs"                ->
          JSONObject(
            Seq(
              "main" ->
                JSONObject(
                  Seq("snapshot-id" -> JSONLong(snapshotId), "type" -> JSONString("branch"))
                )
            )
          ),
        "snapshots" ->
          JSONArray(
            IndexedSeq(
              JSONObject(
                Seq(
                  "snapshot-id"     -> JSONLong(snapshotId),
                  "sequence-number" -> JSONLong(seq),
                  "timestamp-ms"    -> JSONLong(time),
                  "manifest-list"   -> JSONString(s"${location}/${listName}"),
                  "schema-id"       -> JSONLong(schemaId),
                  "summary"         ->
                    JSONObject(
                      Seq(
                        "operation"        -> JSONString("append"),
                        "added-data-files" -> JSONString(entries.size.toString),
                        "added-records"    -> JSONString(rows.toString),
                        "total-data-files" -> JSONString(entries.size.toString),
                        "total-records"    -> JSONString(rows.toString)
                      )
                    )
                )
              )
            )
          ),
        "snapshot-log" ->
          JSONArray(
            IndexedSeq(
              JSONObject(
                Seq("timestamp-ms" -> JSONLong(time), "snapshot-id" -> JSONLong(snapshotId))
              )
            )
          ),
        "metadata-log" -> JSONArray(IndexedSeq.empty)
      )
    )
    storage.put(folder + metadataPath, metadata.toJSON.getBytes(StandardCharsets.UTF_8))
    storage.put(folder + VersionHint, n.toString.getBytes(StandardCharsets.UTF_8))
    if prev.nonEmpty then
      storage.put(folder + ExportFile, state.encode)
    // The replaced export's metadata files: readers that loaded it read files expiry may delete
    val current = Set(metadataPath, manifestName, listName, VersionHint).map(folder + _)
    storage.deleteAll(
      storage.list(folder + MetadataDir, limit = Int.MaxValue).filterNot(current.contains)
    )
    IcebergExportResult(
      row.name,
      s"${dbPath}/${folder.stripSuffix("/")}",
      seq,
      s"${dbPath}/${folder}${metadataPath}",
      entries.size,
      rows,
      follow
    )

  end write

  /** Removes the export of table `name`, releasing its files to expiry. False when it has none */
  def drop(storage: LogStorage, name: String): Boolean =
    checkName(name)
    val folder = folderOf(name)
    val files  = storage.list(folder, limit = Int.MaxValue)
    if files.isEmpty then
      false
    else
      // The metadata first, so no reader starts on an export whose files are released
      storage.deleteAll(files.filterNot(_ == folder + ExportFile))
      storage.delete(folder + ExportFile)
      true

  /** The export of table `name`, if any */
  def read(storage: LogStorage, name: String): Option[Exported] = storage
    .read(folderOf(name) + ExportFile)
    .map(Exported.decode)

  /** Every export of the database */
  def all(storage: LogStorage): Seq[Exported] = storage
    .list(Folder, limit = Int.MaxValue)
    .filter(_.endsWith(s"/${ExportFile}"))
    .flatMap(p => storage.read(p).map(Exported.decode))

  /** The data files some export names: expiry and garbage collection keep them */
  def exportedPaths(storage: LogStorage): Set[String] = all(storage).flatMap(_.files).toSet

  /** The state of an export, `iceberg/<table>/export.json` */
  case class Exported(
      table: String,
      name: String,
      version: Long,
      follow: Boolean,
      metadataVersion: Int,
      files: Seq[String]
  ):
    def encode: Array[Byte] = JSONObject(
      Seq(
        "table"            -> JSONString(table),
        "name"             -> JSONString(name),
        "version"          -> JSONLong(version),
        "follow"           -> JSONBoolean(follow),
        "metadata_version" -> JSONLong(metadataVersion),
        "files"            -> JSONArray(files.map(JSONString(_)).toIndexedSeq)
      )
    ).toJSON.getBytes(StandardCharsets.UTF_8)

  object Exported:
    def decode(bytes: Array[Byte]): Exported =
      val text    = String(bytes, StandardCharsets.UTF_8)
      def invalid = StatusCode
        .UNSUPPORTED_LOG_FORMAT
        .newException(s"Invalid Iceberg export: ${text}")
      JSON.parse(text) match
        case JSONObject(fields) =>
          val m                      = fields.toMap
          def str(k: String): String =
            m.get(k) match
              case Some(JSONString(s)) =>
                s
              case _ =>
                throw invalid
          def num(k: String): Long =
            m.get(k) match
              case Some(JSONLong(v)) =>
                v
              case _ =>
                throw invalid
          Exported(
            str("table"),
            str("name"),
            num("version"),
            m.get("follow") match
              case Some(JSONBoolean(b)) =>
                b
              case _ =>
                false
            ,
            num("metadata_version").toInt,
            m.get("files") match
              case Some(JSONArray(xs)) =>
                xs.map {
                  case JSONString(s) =>
                    s
                  case _ =>
                    throw invalid
                }
              case _ =>
                throw invalid
          )
        case _ =>
          throw invalid
      end match

    end decode

  end Exported

  // ---- Iceberg metadata ----

  // The Iceberg field id of a column: the Parquet field_id L-Store writes for it
  private def fieldId(columnId: Int): Int = columnId + LogTable.FieldIdBase

  // Fails unless every file with field ids numbers them from LogTable.FieldIdBase, as Iceberg
  // readers map them; files without field ids are read by the name mapping
  private def checkFieldIds(dbPath: String, name: String, files: Seq[PartitionRow]): Unit = files
    .foreach { p =>
      val f = wvlet.uni.cloud.parquet.Parquet.open(s"${dbPath}/${p.file.path}")
      try
        val base = f.keyValueMetadata.get(LogTable.FieldIdBaseKey).flatMap(_.toIntOption)
        if f.schema.fields.exists(_.fieldId.isDefined) && !base.contains(LogTable.FieldIdBase) then
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"Data file ${p.file.path} of ${name} numbers its columns from field id 0, which " +
                s"Iceberg readers reject: rewrite the table first (from ${name} save to ${name})"
            )
      finally
        f.close()
    }

  private def checkName(name: String): Unit =
    if name.isEmpty || name.startsWith(".") || name.exists(c => c == '/' || c == '\\' || c == ':')
    then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Table ${name} can't name an export folder")
    LogStorage.checkPath(folderOf(name) + ExportFile)

  // Iceberg v2 promotes int to long and widens a decimal's precision at the same scale; it can't
  // read a file's column as any other type
  private def promotes(fileType: String, icebergType: String): Boolean =
    (IcebergExport.icebergType(fileType), icebergType) match
      case (Some(t), _) if t == icebergType =>
        true
      case (Some("int"), "long") =>
        true
      case (Some(DecimalType(p1, s1)), DecimalType(p2, s2)) =>
        s1 == s2 && p1.toInt <= p2.toInt
      case _ =>
        false

  private def absolute(root: String): String =
    val p = IOPath.parse(root)
    val a =
      if p.isAbsolute then
        p
      else
        IOPath.currentDir.resolve(p)
    a.normalize.posixPath.stripSuffix("/")

  /** A `file:` URI for an absolute local path, as Iceberg metadata records local files */
  private def fileUri(path: String): String =
    if path.startsWith("/") then
      s"file://${path}"
    else
      s"file:///${path}"

  // A stable UUID per database and table, so that readers caching by uuid see one table
  private def uuidOf(db: String, table: String): String =
    def fnv(s: String, seed: Long): Long =
      var h = seed
      s.getBytes(StandardCharsets.UTF_8)
        .foreach { b =>
          h ^= (b & 0xff)
          h *= 0x100000001b3L
        }
      h
    val hi = (fnv(s"${db}/${table}", 0xcbf29ce484222325L) & ~0xf000L) | 0x4000L
    val lo =
      (fnv(s"${table}/${db}", 0x84222325cbf29ce4L) & 0x3fffffffffffffffL) | 0x8000000000000000L
    def hex(v: Long, digits: Int): String =
      val s = java.lang.Long.toHexString(v)
      ("0" * (16 - s.length) + s).takeRight(digits)
    s"${hex(hi >>> 32, 8)}-${hex(hi >>> 16, 4)}-${hex(hi, 4)}-${hex(lo >>> 48, 4)}-${hex(lo, 12)}"

  private def icebergSchema(
      schemaId: Int,
      columns: Seq[(Int, ColumnRow)],
      typeOf: Map[Int, String]
  ): String =
    JSONObject(
      Seq(
        "type"      -> JSONString("struct"),
        "schema-id" -> JSONLong(schemaId),
        "fields"    ->
          JSONArray(
            columns
              .map { (cid, col) =>
                JSONObject(
                  Seq(
                    "id"       -> JSONLong(fieldId(cid)),
                    "name"     -> JSONString(col.name),
                    "required" -> JSONBoolean(false),
                    "type"     -> JSONString(typeOf(cid))
                  )
                )
              }
              .toIndexedSeq
          )
      )
    ).toJSON

  // Each current column's names across the table's schema versions, for files without field ids;
  // a name two columns used is left out, since a reader couldn't tell them apart
  private def nameMapping(
      view: CatalogView,
      id: LogId,
      row: TableRow,
      columns: Seq[(Int, ColumnRow)]
  ): String =
    val all    = (1 to row.schemaVersion).flatMap(v => view.columns(id, v)).distinct
    val owners = all.groupBy(_._2.name.toLowerCase).view.mapValues(_.map(_._1).distinct).toMap
    JSONArray(
      columns
        .map { (cid, _) =>
          val names =
            all
              .collect {
                case (i, col) if i == cid && owners(col.name.toLowerCase).size == 1 =>
                  col.name
              }
              .distinct
          JSONObject(
            Seq(
              "field-id" -> JSONLong(fieldId(cid)),
              "names"    -> JSONArray(names.map(JSONString(_)).toIndexedSeq)
            )
          )
        }
        .toIndexedSeq
    ).toJSON

  // The manifest_entry and data_file record types of a format-2 manifest of an unpartitioned table
  private val dataFileType = AvroType.Record(
    "r2",
    Seq(
      AvroField("content", AvroType.IntT, 134),
      AvroField("file_path", AvroType.StringT, 100),
      AvroField("file_format", AvroType.StringT, 101),
      AvroField("partition", AvroType.Record("r102", Nil), 102),
      AvroField("record_count", AvroType.LongT, 103),
      AvroField("file_size_in_bytes", AvroType.LongT, 104),
      AvroField("value_counts", AvroType.Optional(AvroType.IntMap(119, 120, AvroType.LongT)), 109),
      AvroField(
        "null_value_counts",
        AvroType.Optional(AvroType.IntMap(121, 122, AvroType.LongT)),
        110
      ),
      AvroField("lower_bounds", AvroType.Optional(AvroType.IntMap(126, 127, AvroType.BytesT)), 125),
      AvroField("upper_bounds", AvroType.Optional(AvroType.IntMap(129, 130, AvroType.BytesT)), 128)
    )
  )

  private val manifestEntryType = AvroType.Record(
    "manifest_entry",
    Seq(
      AvroField("status", AvroType.IntT, 0),
      AvroField("snapshot_id", AvroType.Optional(AvroType.LongT), 1),
      AvroField("sequence_number", AvroType.Optional(AvroType.LongT), 3),
      AvroField("file_sequence_number", AvroType.Optional(AvroType.LongT), 4),
      AvroField("data_file", dataFileType, 2)
    )
  )

  private val manifestFileType = AvroType.Record(
    "manifest_file",
    Seq(
      AvroField("manifest_path", AvroType.StringT, 500),
      AvroField("manifest_length", AvroType.LongT, 501),
      AvroField("partition_spec_id", AvroType.IntT, 502),
      AvroField("content", AvroType.IntT, 517),
      AvroField("sequence_number", AvroType.LongT, 515),
      AvroField("min_sequence_number", AvroType.LongT, 516),
      AvroField("added_snapshot_id", AvroType.LongT, 503),
      AvroField("added_files_count", AvroType.IntT, 504),
      AvroField("existing_files_count", AvroType.IntT, 505),
      AvroField("deleted_files_count", AvroType.IntT, 506),
      AvroField("added_rows_count", AvroType.LongT, 512),
      AvroField("existing_rows_count", AvroType.LongT, 513),
      AvroField("deleted_rows_count", AvroType.LongT, 514)
    )
  )

  private def manifestBytes(
      columns: Seq[(Int, ColumnRow)],
      typeOf: Map[Int, String],
      fileCols: Map[Int, Map[Int, ColumnRow]],
      entries: Seq[(PartitionRow, Long)],
      dbPath: String,
      seq: Long,
      schemaId: Int,
      schemaJson: String
  ): Array[Byte] =
    val records = entries.map { (p, bytes) =>
      // Counts and bounds only for the columns the file holds; a column added later reads as null
      val held  = columns.map(_._1).filter(fileCols(p.schemaVersion).contains)
      val stats = p.file.stats.map(s => s.columnId -> s).toMap
      val nulls = held.flatMap(cid => stats.get(cid).map(s => fieldId(cid) -> s.nulls))
      val lower = held.flatMap(cid =>
        stats.get(cid).flatMap(s => bound(s.min, typeOf(cid), upper = false)).map(fieldId(cid) -> _)
      )
      val upper = held.flatMap(cid =>
        stats.get(cid).flatMap(s => bound(s.max, typeOf(cid), upper = true)).map(fieldId(cid) -> _)
      )
      Seq(
        1, // ADDED
        Some(seq),
        None, // inherited from the manifest list
        None,
        Seq(
          0, // data
          fileUri(s"${dbPath}/${p.file.path}"),
          "PARQUET",
          Nil,
          p.file.rows,
          bytes,
          Some(held.map(fieldId(_) -> p.file.rows)),
          Some(nulls),
          Some(lower),
          Some(upper)
        )
      )
    }
    AvroWriter.write(
      manifestEntryType,
      Seq(
        "schema"            -> schemaJson,
        "schema-id"         -> schemaId.toString,
        "partition-spec"    -> "[]",
        "partition-spec-id" -> "0",
        "format-version"    -> "2",
        "content"           -> "data"
      ),
      records
    )

  end manifestBytes

  private def manifestListBytes(
      manifest: Option[(String, Long, Int, Long)],
      seq: Long
  ): Array[Byte] = AvroWriter.write(
    manifestFileType,
    Seq(
      "snapshot-id"        -> seq.toString,
      "parent-snapshot-id" -> "null",
      "sequence-number"    -> seq.toString,
      "format-version"     -> "2"
    ),
    manifest
      .toSeq
      .map { (path, length, files, rows) =>
        Seq(path, length, 0, 0, seq, seq, seq, files, 0, 0, rows, 0L, 0L)
      }
  )

  /**
    * A statistics bound in Iceberg's single-value serialization, when it is exact for Iceberg's
    * order. L-Store compares strings by UTF-16 units and Iceberg by UTF-8 bytes; they agree only
    * when the bound has no unit at or above U+D800, so other string bounds are left out. A zero
    * double bound is widened to -0.0 (lower) or +0.0 (upper), since L-Store equates the two
    */
  private[lstore] def bound(v: LogValue, icebergType: String, upper: Boolean): Option[Array[Byte]] =
    def le(x: Long, n: Int): Array[Byte] = Array.tabulate(n)(i => ((x >>> (8 * i)) & 0xff).toByte)
    (icebergType, v) match
      case ("int" | "date", LongValue(x)) if x >= Int.MinValue && x <= Int.MaxValue =>
        Some(le(x, 4))
      case ("long" | "timestamp" | "timestamptz", LongValue(x)) =>
        Some(le(x, 8))
      case ("double", DoubleValue(d)) if !d.isNaN =>
        val x =
          if d == 0.0 then
            if upper then
              0.0
            else
              -0.0
          else
            d
        Some(le(java.lang.Double.doubleToLongBits(x), 8))
      case ("string", StringValue(s)) if s.forall(_ < '\ud800') =>
        Some(s.getBytes(StandardCharsets.UTF_8))
      case ("boolean", BoolValue(b)) =>
        Some(
          Array(
            if b then
              1.toByte
            else
              0.toByte
          )
        )
      case (t, LongValue(x)) if t.startsWith("decimal(") =>
        Some(java.math.BigInteger.valueOf(x).toByteArray)
      case _ =>
        None
    end match

  end bound

end IcebergExport
