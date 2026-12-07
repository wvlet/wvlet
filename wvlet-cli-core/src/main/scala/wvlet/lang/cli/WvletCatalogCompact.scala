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

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.Name
import wvlet.lang.engine.catalog.lstore.CatalogCheck
import wvlet.lang.engine.catalog.lstore.DatabaseStoreOptions
import wvlet.lang.engine.catalog.lstore.FileRewriteResult
import wvlet.lang.engine.catalog.lstore.LogCatalog
import wvlet.lang.engine.catalog.lstore.LogCatalogCheck
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.engine.catalog.lstore.LogSystemTables
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.runner.TableRows
import wvlet.uni.cli.launcher.argument
import wvlet.uni.cli.launcher.command
import wvlet.uni.cli.launcher.option

import scala.collection.immutable.ListMap

/**
  * `wvlet catalog compact-catalog <database path>` (and its deprecated alias `compact`),
  * `wvlet catalog rewrite-files <database path> [table]`,
  * `wvlet catalog export-iceberg <database path> <table> [--at <version>]`, and
  * `wvlet catalog check <database path>`, shared by the JVM, npm, and Native CLIs: the JVM
  * `catalog` group mixes it in, and npm and Native register [[WvletCatalogCoreCommand]]
  */
trait WvletCatalogCompactCommand:

  @command(description = "Compact an L-Store database's catalog: move file statistics into a root")
  def `compact-catalog`(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      path: String,
      @option(prefix = "--profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit = print(
    WvletCatalogCompactCommand.compact(path, WvletCatalogCompactCommand.options(profile))
  )

  @command(description = "Deprecated alias of compact-catalog, to be removed in the next release")
  def compact(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      path: String,
      @option(prefix = "--profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    System.err.println("wvlet catalog compact is deprecated: use wvlet catalog compact-catalog")
    print(WvletCatalogCompactCommand.compact(path, WvletCatalogCompactCommand.options(profile)))

  @command(description =
    "Rewrite an L-Store table's small data files into larger sorted ones (all tables without one)"
  )
  def `rewrite-files`(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      path: String,
      @argument(description = "The table to rewrite (default: every table)")
      table: Option[String] = None,
      @option(prefix = "--profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit = print(
    WvletCatalogCompactCommand.rewriteFiles(
      path,
      table,
      WvletCatalogCompactCommand.options(profile)
    )
  )

  @command(description =
    "Write a read-only Iceberg view of an L-Store table under iceberg/<table>/ in the database"
  )
  def `export-iceberg`(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      path: String,
      @argument(description = "The table to export")
      table: String,
      @option(prefix = "--at", description = "The version to export (default: the latest)")
      at: Option[String] = None,
      @option(prefix = "--profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit = print(
    WvletCatalogCompactCommand.exportIceberg(
      path,
      table,
      at,
      WvletCatalogCompactCommand.options(profile)
    )
  )

  @command(description =
    "Check an L-Store database: log checksums, data files and their checksums, and roots"
  )
  def check(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      path: String,
      @option(prefix = "--profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    val result = WvletCatalogCompactCommand.check(path, WvletCatalogCompactCommand.options(profile))
    print(result.report(path))
    if !result.ok then
      val code =
        if result.issues.forall(i => i.kind == "data_file" || i.kind == "partition_set") then
          StatusCode.CORRUPTED_DATA_FILE
        else
          StatusCode.CORRUPTED_LOG_RECORD
      throw code.newException(
        s"${path} failed its check with ${result.issues.size} issue" + (
          if result.issues.size == 1 then
            ""
          else
            "s"
        )
      )

end WvletCatalogCompactCommand

object WvletCatalogCompactCommand:
  /** The store options of `--profile`, an AWS profile as `with profile:` names one */
  def options(profile: Option[String]): DatabaseStoreOptions =
    profile.fold(DatabaseStoreOptions.default)(DatabaseStoreOptions.default.withProfile)

  /**
    * Compacts the L-Store database at `path` at its latest version, and returns the report: the
    * root's version, the tables rewritten, and the rows of `system.roots`
    */
  def compact(path: String, options: DatabaseStoreOptions = DatabaseStoreOptions.default): String =
    val root   = path.stripSuffix("/")
    val w      = new LogWarehouse(root, LogWarehouse.open(root, options))
    val result = w.compactNow()
    val header =
      result.root match
        case None =>
          s"${path} has no versions to compact\n"
        case Some(seq) =>
          val tables =
            if result.tables.isEmpty then
              "no tables changed since the last root"
            else
              s"rewrote ${result.tables.mkString(", ")}"
          s"Compacted ${path} at version ${seq}: ${tables}\n"
    val schema = LogSystemTables.schemas("roots")
    val names  = schema.fields.map(_.name).toList
    val rows   = LogSystemTables
      .rootRows(w.catalog.root, w.catalog.latest)
      .map(r => ListMap.from(names.zip(r)))
    val relationType = DataType.SchemaType(
      None,
      Name.NoTypeName,
      schema.fields.map(f => NamedType(Name.termName(f.name), f.ptype.toDataType)).toList
    )
    header + TableRows(relationType, rows, rows.size).toPrettyBox() + "\n"

  end compact

  /**
    * Rewrites the small data files of `table` (or of every table) of the L-Store database at
    * `path`, and returns the report: a line and a table of files and bytes before and after
    */
  def rewriteFiles(
      path: String,
      table: Option[String],
      options: DatabaseStoreOptions = DatabaseStoreOptions.default
  ): String =
    val root   = path.stripSuffix("/")
    val w      = new LogWarehouse(root, LogWarehouse.open(root, options))
    val result =
      table match
        case Some(t) =>
          FileRewriteResult(Seq(w.rewriteFiles(t)))
        case None =>
          w.rewriteAllFiles()
    val merged = result.tables.filter(_.version.isDefined)
    val header =
      if merged.isEmpty then
        s"${path} has no small files to rewrite\n"
      else
        s"Rewrote ${merged.map(_.table).mkString(", ")} in ${path}\n"
    val columns = List(
      "table",
      "version",
      "files_before",
      "files_after",
      "bytes_before",
      "bytes_after",
      "files_merged"
    )
    val rows = result
      .tables
      .map { r =>
        ListMap.from(
          columns.zip(
            List(
              r.table,
              r.version.map(_.toString).getOrElse(""),
              r.filesBefore.toString,
              r.filesAfter.toString,
              r.bytesBefore.toString,
              r.bytesAfter.toString,
              r.filesMerged.toString
            )
          )
        )
      }
    val relationType = DataType.SchemaType(
      None,
      Name.NoTypeName,
      columns.map(c => NamedType(Name.termName(c), DataType.StringType))
    )
    header + TableRows(relationType, rows, rows.size).toPrettyBox() + "\n"

  end rewriteFiles

  /**
    * Exports `table` of the L-Store database at `path` at version `at` (the latest when None) as
    * Iceberg metadata, and returns the report: where it is and what it holds
    */
  def exportIceberg(
      path: String,
      table: String,
      at: Option[String],
      options: DatabaseStoreOptions = DatabaseStoreOptions.default
  ): String =
    val version = at.map(v =>
      v.toLongOption
        .filter(_ > 0)
        .getOrElse(
          throw StatusCode.INVALID_ARGUMENT.newException(s"--at must be a version number: ${v}")
        )
    )
    val root = path.stripSuffix("/")
    val w    = new LogWarehouse(root, LogWarehouse.open(root, options))
    val r    = w.exportIceberg(table, version)
    s"${r}\nRead it with iceberg_scan('${r.path}') or from ${r.metadata}\n"

  /**
    * Checks the L-Store database at `path`, every branch; reads only. It reads the storage without
    * opening the catalog, so a damaged log is reported rather than failing the open
    */
  def check(
      path: String,
      options: DatabaseStoreOptions = DatabaseStoreOptions.default
  ): CatalogCheck =
    val storage = LogDatabases.storage(path.stripSuffix("/"), options)
    if !LogCatalog.exists(storage) then
      LogWarehouse.open(
        path.stripSuffix("/"),
        options
      ) // fails with the usual "No L-Store database" error
    LogCatalogCheck.run(storage)

end WvletCatalogCompactCommand

/**
  * The `wvlet catalog` group of the npm and Native CLIs: `compact-catalog`, `rewrite-files`,
  * `export-iceberg`, `check`, `expire`, and `remove-orphans`
  */
class WvletCatalogCoreCommand(opts: WvletCliGlobalOption)
    extends WvletCatalogCompactCommand
    with WvletCatalogExpireCommand:
  @command(description = "Show the usage of catalog commands", isDefault = true)
  def help: Unit = println(
    "Usage: wvlet catalog (compact-catalog|rewrite-files|export-iceberg|check|expire|remove-orphans) <database path> [--profile <AWS profile>] (catalog import and diff are in the JVM CLI)"
  )
