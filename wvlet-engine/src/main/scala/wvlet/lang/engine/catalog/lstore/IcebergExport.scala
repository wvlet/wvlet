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
import wvlet.lang.api.StatusCode
import wvlet.lang.engine.vector.PType
import wvlet.lang.lstore.LogBranches
import wvlet.lang.lstore.LogFileInfo
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogValue
import wvlet.lang.lstore.LogValue.*
import wvlet.uni.io.IOPath
import wvlet.lang.engine.expr.Encoding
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
  * An Iceberg view of a table for clients of an Iceberg REST catalog
  *
  * @param location
  *   the URI of the metadata file
  * @param metadata
  *   the contents of that file
  * @param files
  *   the URIs of everything that a reader of this version opens: the metadata and the data files
  */
case class ServedIcebergTable(location: String, metadata: JSONObject, files: Seq[String])

/**
  * A read-only Iceberg v2 view of an L-Store table at a version, under `iceberg/<table>/` of the
  * database: `metadata/v<N>.metadata.json`, a manifest list, and one manifest naming the version's
  * data files by absolute path. No data is copied; field ids are the catalog's column ids, which
  * L-Store writes as Parquet `field_id`s.
  *
  * `export.json` records the table, version, whether the export follows the latest version, and the
  * data file paths: expiry and garbage collection keep those files until the export is replaced or
  * dropped ([[exportedPaths]]). `exports/<table id>/` names the export folders of each table, so a
  * refresh after a commit finds them without listing.
  *
  * A branch's exports and index are under its folder `branches/<name>/<id>/` (its scope); main's
  * are at the database's top.
  */
object IcebergExport:
  val Folder = "iceberg/"

  private val ExportFile  = "export.json"
  private val IndexFolder = "exports/"
  private val DecimalType = """decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)""".r
  private val MetadataDir = "metadata/"
  private val VersionHint = "metadata/version-hint.text"

  /** The folder under which the exports of catalog `c`'s branch live: empty for main */
  def scopeOf(c: LogCatalog): String =
    if c.branch == LogBranches.Main then
      ""
    else
      LogBranches.folder(c.branch, c.branchId)

  /** The export folder of table `name` in `scope` */
  def folderOf(scope: String, name: String): String = s"${scope}${Folder}${name.toLowerCase}/"

  /**
    * Iceberg's type for column id `columnId` of an L-Store type, if it maps exactly: a type name,
    * or the JSON of a list, struct, or map with the field ids of [[LogTable.fieldIdsOf]]
    */
  def icebergType(columnId: Int, dataType: String): Option[String] =
    if NestedTypeNames.isNested(dataType) then
      val t   = LogWarehouse.ptypeOf(dataType)
      val ids = LogTable.fieldIdsOf(columnId, t).iterator.drop(1)
      nestedType(t, ids).map(_.toJSON)
    else
      scalarType(dataType)

  // Iceberg's type for `t`, whose fields take `ids` in the order of DataFileWriter.fieldIdsOf
  private def nestedType(t: PType, ids: Iterator[Int]): Option[JSONValue] =
    def nested(kind: String, fields: (String, JSONValue)*) = JSONObject(
      ("type" -> JSONString(kind)) +: fields
    )
    t match
      case PType.ListT(e) =>
        val id = ids.next()
        nestedType(e, ids).map(x =>
          nested(
            "list",
            "element-id"       -> JSONLong(id),
            "element"          -> x,
            "element-required" -> JSONBoolean(false)
          )
        )
      case PType.MapT(k, v) =>
        val keyId = ids.next()
        for
          key <- nestedType(k, ids)
          id = ids.next()
          value <- nestedType(v, ids)
        yield nested(
          "map",
          "key-id"         -> JSONLong(keyId),
          "key"            -> key,
          "value-id"       -> JSONLong(id),
          "value"          -> value,
          "value-required" -> JSONBoolean(false)
        )
      case PType.StructT(fields) =>
        val types = fields.map { (n, f) =>
          val id = ids.next()
          nestedType(f, ids).map(schemaField(id, n, _))
        }
        Option.when(types.forall(_.isDefined))(
          nested("struct", "fields" -> JSONArray(types.flatten.toIndexedSeq))
        )
      case PType.TimeT =>
        Some(JSONString("time"))
      case scalar =>
        scalarType(LogWarehouse.catalogName(scalar)).map(JSONString(_))
    end match

  end nestedType

  private def schemaField(id: Int, name: String, tpe: JSONValue): JSONValue = JSONObject(
    Seq(
      "id"       -> JSONLong(id),
      "name"     -> JSONString(name),
      "required" -> JSONBoolean(false),
      "type"     -> tpe
    )
  )

  private def scalarType(dataType: String): Option[String] =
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
      case "binary" =>
        Some("binary")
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
    * The name of table `row` as its export names it: `<table>`, or `<schema>.<table>` outside the
    * implicit `main`. It is the export's folder name at its first export
    */
  def nameOf(view: CatalogReader, row: TableRow): String = nameOf(
    row.schema.flatMap(view.schemaName),
    row.name
  )

  /** The export name of table `table` of `schema` (None: `main`) */
  def nameOf(schema: Option[String], table: String): String =
    schema.fold(table)(s => s"${s}.${table}")

  /** Fails when table `id`, named `name`, has delete files in `view`, which an export can't hold */
  def checkNoDeletes(view: CatalogView, id: LogId, name: String): Unit =
    if view.deleteFiles(id).nonEmpty then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"${name} has delete files at version ${view.seq}, which an Iceberg export can't hold " +
            "yet: compact it with rewrite_files first"
        )

  /**
    * Writes the export of table id `table` of catalog `c` at `version` (the latest when None).
    * `root` is the database's folder, which the metadata names the data files under. `follow` marks
    * an export of the latest version to be refreshed after writes. `into` names the export's
    * folder, which keeps the table's name ([[nameOf]]) at its first export across renames. With
    * `keepsReplaced`, garbage collection deletes the replaced metadata, not this export
    */
  def write(
      c: LogCatalog,
      root: String,
      table: LogId,
      version: Option[Long] = None,
      now: Long = System.currentTimeMillis(),
      into: Option[String] = None,
      keepsReplaced: Boolean = false
  ): IcebergExportResult =
    var result = Option.empty[IcebergExportResult]
    var taken  = 0
    var tries  = 0
    while result.isEmpty do
      tries += 1
      attempt(
        c,
        root,
        table,
        version,
        now,
        into,
        taken,
        last = tries >= MaxTries,
        keepsReplaced = keepsReplaced
      ) match
        case Right(r) =>
          result = Some(r)
        case Left(n) =>
          taken = taken.max(n)
          // Racing exports of one folder take turns
          LogStorage.jitter(20L * tries)
    result.get

  end write

  /**
    * The table `row` as of `c`'s version `seq`, for clients of a REST catalog. It is an export of
    * its own, `iceberg/main.<name>/`, a name that no other export has, so `call export_iceberg()`
    * and its versions stay apart. It is written again only once the table has changed. Clients may
    * still read the replaced one, so its files stay until garbage collection
    */
  def serve(c: LogCatalog, root: String, id: LogId, seq: Long, dbName: String): ServedIcebergTable =
    val view    = c.at(seq)
    val row     = view.table(id).get
    val name    = s"main.${nameOf(view, row)}"
    val scope   = scopeOf(c)
    val storage = c.database
    val folder  = folderOf(scope, name)

    val files                                          = view.files(id).map(_._2.file.path)
    def load(version: Int): Option[ServedIcebergTable] =
      val file = s"${folder}${MetadataDir}v${version}.metadata.json"
      storage
        .read(file)
        .map(b => JSON.parse(String(b, StandardCharsets.UTF_8)))
        .collect { case o: JSONObject =>
          val lists = manifestListsOf(o)
          val own   = Seq(file, s"${folder}${MetadataDir}${version}-m0.avro")
          ServedIcebergTable(
            uriOf(absolute(root), file),
            o,
            (own ++ files).distinct.map(uriOf(absolute(root), _)) ++ lists
          )
        }
    // The metadata itself tells what it covers. The export.json of an unfinished export names the
    // older metadata, but the new files
    def isCurrent(t: ServedIcebergTable): Boolean =
      t.metadata.get("current-schema-id").contains(JSONLong(row.schemaVersion)) &&
        t.metadata
          .get("properties")
          .collect { case p: JSONObject =>
            p.get(TableProperty).contains(JSONString(id.toString)) &&
            p.get(FilesProperty).contains(JSONString(digestOf(files)))
          }
          .contains(true)

    read(storage, scope, name)
      .flatMap(e => load(e.metadataVersion))
      .filter(isCurrent)
      .getOrElse {
        val written = write(c, root, id, Some(seq), into = Some(name), keepsReplaced = true)
        // Another server may have made its own export current since
        versionOf(written.metadata)
          .flatMap(load)
          .getOrElse(
            throw StatusCode
              .COMMIT_CONFLICT
              .newException(s"The Iceberg metadata of ${dbName} was replaced meanwhile: retry")
          )
      }

  end serve

  private def versionOf(metadata: String): Option[Int] =
    metadata.drop(metadata.lastIndexOf('/') + 1) match
      case MetadataName(n) =>
        n.toIntOption
      case _ =>
        None

  private def manifestListsOf(metadata: JSONObject): Seq[String] =
    metadata.get("snapshots") match
      case Some(JSONArray(snapshots)) =>
        snapshots
          .collect { case s: JSONObject =>
            s.get("manifest-list")
          }
          .collect { case Some(JSONString(uri)) =>
            uri
          }
      case _ =>
        Nil

  private val TableProperty = "wvlet.lstore.table"
  private val FilesProperty = "wvlet.lstore.files"

  private def digestOf(files: Seq[String]): String = Encoding.sha256(
    files.distinct.sorted.mkString("\n").getBytes(StandardCharsets.UTF_8)
  )

  // How many times an export claims a metadata version before it gives up on concurrent exports
  private val MaxTries = 16

  // One try of `write`: Left(n) when another export took metadata version n, or a newer one before
  // this try's metadata became current, so the export retries above it (a following export at the
  // latest version); on the last try, it fails instead or keeps this try's export
  private def attempt(
      c: LogCatalog,
      root: String,
      id: LogId,
      version: Option[Long],
      now: Long,
      into: Option[String],
      taken: Int,
      last: Boolean,
      keepsReplaced: Boolean
  ): Either[Int, IcebergExportResult] =
    val scope   = scopeOf(c)
    val storage = c.database
    val seq     = version.getOrElse(c.head)
    val view    = c.at(seq)
    val row     = view
      .table(id)
      .getOrElse(
        throw StatusCode
          .TABLE_NOT_FOUND
          .newException(
            s"The table of export ${into.getOrElse(id.toString)} is not found at version ${seq}"
          )
      )
    val name       = nameOf(view, row)
    val exportName = into.getOrElse(name)
    checkName(exportName)
    CatalogExpiry.checkRetained(c, Some(id), seq, name)
    val columns = view.schema(id)
    val types   = columns.map { (cid, col) =>
      cid ->
        icebergType(cid, col.dataType).getOrElse(
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"Column ${col.name} of ${name} has type ${col.dataType}, which has no exact " +
                "Iceberg type"
            )
        )
    }
    val typeOf = types.toMap
    checkNoDeletes(view, id, name)
    val files = view.files(id)
    files
      .map(_._2.file)
      .find(_.isExternal)
      .foreach { f =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"${name} has files of the format ${f.format.get}, such as ${f.path}, which Iceberg " +
              s"can't read: turn them into Parquet first (call rewrite_files('${name}'))"
          )
      }
    // The columns of each schema version the files were written with
    val versions = files.map(_._2.schemaVersion).distinct
    val fileCols =
      versions.map(v => v -> view.columns(id, v).map((cid, col) => cid -> col).toMap).toMap
    fileCols.foreach { (_, cols) =>
      cols.foreach { (cid, col) =>
        typeOf
          .get(cid)
          .foreach { t =>
            if !promotes(icebergType(cid, col.dataType), t) then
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

    val dbPath  = absolute(root)
    val before  = read(storage, scope, exportName)
    val folder  = folderOf(scope, exportName)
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

    val hint         = readHint(storage, folder)
    val n            = hint.max(before.map(_.metadataVersion).getOrElse(0)).max(taken) + 1
    val location     = uriOf(dbPath, folder.stripSuffix("/"))
    val snapshotId   = seq
    val manifestName = s"${MetadataDir}${n}-m0.avro"
    val listName     = s"${MetadataDir}snap-${snapshotId}-${n}.avro"
    val metadataPath = s"${MetadataDir}v${n}.metadata.json"
    val schemaId     = row.schemaVersion
    val schemaJson   = icebergSchema(schemaId, columns, typeOf)
    val manifest     = manifestBytes(
      columns,
      typeOf,
      fileCols,
      entries,
      dbPath,
      seq,
      schemaId,
      schemaJson
    )
    // The manifest claims metadata version n before anything else is written: only its writer pins
    // files for n and writes its manifest list and metadata. Equal bytes are an export of the same
    // version and files, so finding them is success too
    if !storage.putOwnIfAbsent(folder + manifestName, manifest) then
      if last then
        throw StatusCode
          .COMMIT_CONFLICT
          .newException(
            s"Concurrent Iceberg exports of ${name} took ${MaxTries} metadata versions: retry"
          )
      return Left(topClaim(storage, folder, n))

    // Read after the claim, so an export that finished before it is the one this replaces
    val prev   = read(storage, scope, exportName)
    val follow = version.isEmpty
    val state  = Exported(tableId, exportName, seq, follow, n, entries.map(_._1.file.path).distinct)
    // Pin the files before checking the version is still retained, so an expiry pass either sees
    // the pin or has moved the floor this check reads (as expiry records floors before deleting).
    // Until the new metadata is written, export.json names the replaced export's version and
    // metadata, so a failed export leaves them deletable by name, and their files pinned
    val pinned =
      prev.fold(state)(p => state.copy(version = p.version, metadataVersion = p.metadataVersion))
    storage.put(
      folder + ExportFile,
      pinned.copy(files = (state.files ++ prev.fold(Seq.empty[String])(_.files)).distinct).encode
    )
    CatalogExpiry.checkRetained(c, Some(id), seq, name)
    // The folder now holds this table's export: a dropped table that had it no longer refreshes it
    prev
      .filter(_.table != tableId)
      .foreach(p => updateIndex(storage, scope, p.table)(_.filterNot(_ == exportName)))
    updateIndex(storage, scope, tableId)(names => (names :+ exportName).distinct)

    // Every schema version, so readers know the field ids of dropped columns that older files hold
    // and map those files by id (uni reads a file by id only when every id in it is known)
    val typed = (1 until row.schemaVersion).map(v =>
      v -> view.columns(id, v).flatMap((cid, c) => icebergType(cid, c.dataType).map((cid, c, _)))
    )
    val history = typed.map((v, cols) =>
      icebergSchema(v, cols.map(x => x._1 -> x._2), cols.map(x => x._1 -> x._3).toMap)
    )
    // The ids of the fields inside nested columns are above those of the columns
    val lastFieldId = (typed.flatMap(_._2).map(x => x._1 -> x._2) ++ columns)
      .flatMap((cid, c) => LogTable.fieldIdsOf(cid, LogWarehouse.ptypeOf(c.dataType)))
      .appended(fieldId(row.nextColumnId - 1))
      .max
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
        "last-column-id"       -> JSONLong(lastFieldId.toLong),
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
              TableProperty          -> JSONString(tableId),
              "wvlet.lstore.version" -> JSONString(seq.toString)
            ) ++ Option.when(keepsReplaced)(FilesProperty -> JSONString(digestOf(state.files)))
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
    // An export above n that finished meanwhile is current: export the latest version again above
    // it rather than make this one current (this try's pin may have replaced its export.json)
    val current = readHint(storage, folder)
    if current > n && !last then
      storage.deleteAll(Seq(folder + metadataPath, folder + listName))
      return Left(current)
    storage.put(folder + VersionHint, n.toString.getBytes(StandardCharsets.UTF_8))
    // Also without a replaced export: a racing one may have written export.json since
    storage.put(folder + ExportFile, state.encode)
    // The replaced export's claim stays until garbage collection, so claims above n stay dense
    prev
      .filter(p => !keepsReplaced && p.metadataVersion < n)
      .foreach(p => storage.deleteAll(metadataFiles(p).filterNot(isClaim).map(folder + _)))
    // An export above n may have finished before this hint, and deleted the metadata of n that
    // another export of the same version wrote: retry above the newest claim. One without metadata
    // yet writes its own hint later, but a following export can't leave the latest version to it
    val newer =
      if last then
        None
      else
        claimsAbove(storage, folder, n).find((k, m) =>
          (follow && !java.util.Arrays.equals(m, manifest)) ||
            storage.info(folder + s"${MetadataDir}v${k}.metadata.json").isDefined
        )
    if newer.isDefined then
      Left(topClaim(storage, folder, newer.get._1))
    else
      Right(
        IcebergExportResult(
          name,
          s"${dbPath}/${folder.stripSuffix("/")}",
          seq,
          s"${dbPath}/${folder}${metadataPath}",
          entries.size,
          rows,
          follow
        )
      )

  end attempt

  private def readHint(storage: LogStorage, folder: String): Int = storage
    .read(folder + VersionHint)
    .flatMap(b => String(b, StandardCharsets.UTF_8).trim.toIntOption)
    .getOrElse(0)

  // The metadata files an export wrote, named by its metadata version and exported version
  private def metadataFiles(e: Exported): Seq[String] = Seq(
    s"${MetadataDir}v${e.metadataVersion}.metadata.json",
    s"${MetadataDir}${e.metadataVersion}-m0.avro",
    s"${MetadataDir}snap-${e.version}-${e.metadataVersion}.avro"
  )

  private val ClaimName    = """(\d+)-m0\.avro""".r
  private val MetadataName = """v(\d+)\.metadata\.json""".r
  private val ListName     = """snap-\d+-(\d+)\.avro""".r

  private def isClaim(file: String): Boolean = ClaimName.matches(file.stripPrefix(MetadataDir))

  // The metadata version a file of an export folder belongs to: its claim, manifest list, or
  // metadata
  private def metadataVersionOf(file: String): Option[Int] =
    file.stripPrefix(MetadataDir) match
      case ClaimName(n) =>
        n.toIntOption
      case MetadataName(n) =>
        n.toIntOption
      case ListName(n) =>
        n.toIntOption
      case _ =>
        None

  // The claims above metadata version n, read by name until one is missing (claims are dense)
  private def claimsAbove(
      storage: LogStorage,
      folder: String,
      n: Int
  ): Iterator[(Int, Array[Byte])] = Iterator
    .from(n + 1)
    .map(k => storage.read(folder + s"${MetadataDir}${k}-m0.avro").map(k -> _))
    .takeWhile(_.isDefined)
    .map(_.get)

  // The newest claim from metadata version n up, which an export retries above; by info, as
  // replaced exports' claims (full manifests) stay until garbage collection
  private def topClaim(storage: LogStorage, folder: String, n: Int): Int =
    Iterator
      .from(n + 1)
      .takeWhile(k => storage.info(folder + s"${MetadataDir}${k}-m0.avro").isDefined)
      .foldLeft(n)((_, k) => k)

  /**
    * Removes the export `name` in `scope`, releasing its files to expiry. False when it has none
    */
  def drop(storage: LogStorage, scope: String, name: String): Boolean =
    checkName(name)
    val folder = folderOf(scope, name)
    read(storage, scope, name) match
      case None =>
        false
      case Some(e) =>
        // The metadata first, so no reader starts on an export whose files are released
        storage.deleteAll((VersionHint +: metadataFiles(e)).map(folder + _))
        updateIndex(storage, scope, e.table)(_.filterNot(_ == name))
        // Claims of replaced exports stay for garbage collection: a new export here reads past
        // them by name
        storage.delete(folder + ExportFile)
        true

  /** The export `name` in `scope`, if any */
  def read(storage: LogStorage, scope: String, name: String): Option[Exported] = storage
    .read(folderOf(scope, name) + ExportFile)
    .map(Exported.decode)

  /**
    * The exports of table id `table` in `scope`, found by its index without listing: those whose
    * folder the table has kept
    */
  def ofTable(storage: LogStorage, scope: String, table: String): Seq[Exported] = Index
    .latest(storage, scope, table)
    .names
    .flatMap(read(storage, scope, _))
    .filter(_.table == table)

  /** Every export in each of `scopes`, by listing their export folders (for maintenance) */
  def all(storage: LogStorage, scopes: Seq[String]): Seq[Exported] = scopes
    .distinct
    .flatMap { scope =>
      storage
        .list(scope + Folder, limit = Int.MaxValue)
        .filter(_.endsWith(s"/${ExportFile}"))
        .flatMap(p => storage.read(p).map(Exported.decode))
    }

  /**
    * The data files some export of `scopes` names: expiry and garbage collection keep them. A
    * dropped branch's exports go with its folder
    */
  def exportedPaths(storage: LogStorage, scopes: Seq[String]): Set[String] =
    all(storage, scopes).flatMap(_.files).toSet

  /**
    * For garbage collection, from one listing of each scope's export folders: the data files some
    * export names, the files of export folders no export names, with their listed info, and the
    * folders that hold an export. An export folder names its `export.json` and `version-hint.text`,
    * the metadata, manifest list, and manifest of the version `export.json` records, and those of
    * the metadata version the hint names. Other files are claims and metadata of replaced exports,
    * tries that lost or crashed, exports still running (which the grace period protects), and a
    * dropped export's leftovers
    */
  def unnamed(
      storage: LogStorage,
      scopes: Seq[String]
  ): (Set[String], Seq[(String, Seq[(String, Option[LogFileInfo])])], Set[String]) =
    val perFolder = scopes
      .distinct
      .flatMap { scope =>
        // Listed before reading what names the files, so a file written in between is never one
        val listed = storage.listInfo(scope + Folder).toIndexedSeq
        listed
          .groupBy((p, _) => p.stripPrefix(scope + Folder).takeWhile(_ != '/'))
          .toSeq
          .sortBy(_._1)
          .map { (name, files) =>
            val folder       = s"${scope}${Folder}${name}/"
            val (e, isNamed) = namedIn(storage, folder)
            (e.map(_.files), folder -> files.filterNot((p, _) => isNamed(p)))
          }
      }
    (
      perFolder.flatMap(_._1).flatten.toSet,
      perFolder.map(_._2).filter(_._2.nonEmpty),
      perFolder.filter(_._1.isDefined).map(_._2._1).toSet
    )

  /**
    * Deletes the files [[unnamed]] found in each export folder that are older than `cutoff`, and
    * returns them with their sizes. A new export may reuse a version's file names, so each folder's
    * `export.json` and hint are read again, each file's age is read again, and claims go after the
    * other files
    */
  def sweep(
      storage: LogStorage,
      folders: Seq[(String, Seq[(String, Option[LogFileInfo])])],
      cutoff: Long
  ): Seq[(String, Long)] = folders.flatMap { (folder, files) =>
    val listedOld = files.collect {
      case (p, info) if info.forall(_.modifiedMillis < cutoff) =>
        p
    }
    if listedOld.isEmpty then
      Nil
    else
      val (_, isNamed)     = namedIn(storage, folder)
      val (claims, others) = listedOld
        .filterNot(isNamed)
        .partition(p => isClaim(p.stripPrefix(folder)))
      def deleteOld(paths: Seq[String]): Seq[(String, Long)] =
        val old = paths.flatMap(p =>
          storage.info(p).filter(_.modifiedMillis < cutoff).map(i => p -> i.size)
        )
        storage.deleteAll(old.map(_._1))
        old
      deleteOld(others) ++ deleteOld(claims)
  }

  // The export of `folder` and whether it names a path: its export.json and hint, the files of the
  // version export.json records, and those of the metadata version the hint names
  private def namedIn(storage: LogStorage, folder: String): (Option[Exported], String => Boolean) =
    val e                           = storage.read(folder + ExportFile).map(Exported.decode)
    val hint                        = readHint(storage, folder)
    val kept                        = Set(ExportFile, VersionHint) ++ e.toSeq.flatMap(metadataFiles)
    def isNamed(p: String): Boolean =
      val rel = p.stripPrefix(folder)
      kept.contains(rel) || (hint > 0 && metadataVersionOf(rel).contains(hint))
    (e, isNamed)

  // ---- The index: exports/<table id>/<revision>.json ----

  /**
    * Changes the index of table id `table` in `scope` to `f` of its folder names, by putting the
    * next revision if absent. A lost put reads the winner and applies `f` on top, so concurrent
    * exports of one table all stay indexed
    */
  private def updateIndex(storage: LogStorage, scope: String, table: String)(
      f: Seq[String] => Seq[String]
  ): Unit =
    var done = false
    while !done do
      val current = Index.latest(storage, scope, table)
      val names   = f(current.names).distinct.sorted
      done =
        names == current.names || {
          val next = Index(current.revision + 1, names)
          // Another writer's equal bytes are an equal index, so finding them is success too
          storage.putOwnIfAbsent(Index.pathOf(scope, table, next.revision), next.encode)
        }

  /** The export folders of a table id, as revision `revision` of its index names them */
  private[lstore] case class Index(revision: Long, names: Seq[String]):
    def encode: Array[Byte] = JSONObject(
      Seq("iceberg" -> JSONArray(names.map(JSONString(_)).toIndexedSeq))
    ).toJSON.getBytes(StandardCharsets.UTF_8)

  private[lstore] object Index:
    def pathOf(scope: String, table: String, revision: Long): String =
      f"${scope}${IndexFolder}${table}/${revision}%020d.json"

    /** The latest revision, found by reading 1, 2, ... by name until one is missing */
    def latest(storage: LogStorage, scope: String, table: String): Index =
      Iterator
        .from(1)
        .map { r =>
          val path = pathOf(scope, table, r)
          storage.read(path).map(b => Index(r, decode(b, path)))
        }
        .takeWhile(_.isDefined)
        .flatten
        .foldLeft(Index(0, Nil))((_, next) => next)

    private[lstore] def decode(bytes: Array[Byte], path: String): Seq[String] =
      val text    = String(bytes, StandardCharsets.UTF_8)
      def invalid = StatusCode
        .UNSUPPORTED_LOG_FORMAT
        .newException(s"Invalid export index ${path}: ${text}")
      JsonRecord.parse(s"export index ${path}", text) match
        case JSONObject(Seq(("iceberg", JSONArray(names)))) =>
          names.map {
            case JSONString(s) =>
              s
            case _ =>
              throw invalid
          }
        case _ =>
          throw invalid

  end Index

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
      JsonRecord.parse("Iceberg export", text) match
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
  private def fieldId(columnId: Int): Int = LogTable.fieldIdOf(columnId)

  private def checkName(name: String): Unit =
    if name.isEmpty || name.startsWith(".") || name.exists(c => c == '/' || c == '\\' || c == ':')
    then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Table ${name} can't name an export folder")
    LogStorage.checkPath(folderOf("", name) + ExportFile)

  // Iceberg v2 promotes int to long and widens a decimal's precision at the same scale; it can't
  // read a file's column as any other type
  private def promotes(fileType: Option[String], icebergType: String): Boolean =
    (fileType, icebergType) match
      case (Some(t), _) if t == icebergType =>
        true
      case (Some("int"), "long") =>
        true
      case (Some(DecimalType(p1, s1)), DecimalType(p2, s2)) =>
        s1 == s2 && p1.toInt <= p2.toInt
      case _ =>
        false

  // The database's folder: an absolute local path, or the URI of an object-store prefix
  private def absolute(root: String): String =
    if LogDatabases.isObjectStore(root) then
      root.stripSuffix("/")
    else
      val p = IOPath.parse(root)
      val a =
        if p.isAbsolute then
          p
        else
          IOPath.currentDir.resolve(p)
      a.normalize.posixPath.stripSuffix("/")

  // The URI Iceberg metadata names `rel` of the database at `dbPath` by
  private def uriOf(dbPath: String, rel: String): String =
    if LogDatabases.isObjectStore(dbPath) then
      s"${dbPath}/${rel}"
    else
      fileUri(s"${dbPath}/${rel}")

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
                val tpe =
                  if NestedTypeNames.isNested(col.dataType) then
                    JSON.parse(typeOf(cid))
                  else
                    JSONString(typeOf(cid))
                schemaField(fieldId(cid), col.name, tpe)
              }
              .toIndexedSeq
          )
      )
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
      val held = columns.map(_._1).filter(fileCols(p.schemaVersion).contains)
      // Iceberg counts the values of the fields inside a nested column, not the column's
      val nested = columns.collect {
        case (cid, c) if NestedTypeNames.isNested(c.dataType) =>
          cid
      }
      val counted = held.diff(nested)
      val stats   = p.file.stats.map(s => s.columnId -> s).toMap
      val nulls   = held.flatMap(cid => stats.get(cid).map(s => fieldId(cid) -> s.nulls))
      val lower   = held.flatMap(cid =>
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
          uriOf(dbPath, p.file.path),
          "PARQUET",
          Nil,
          p.file.rows,
          bytes,
          Some(counted.map(fieldId(_) -> p.file.rows)),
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
