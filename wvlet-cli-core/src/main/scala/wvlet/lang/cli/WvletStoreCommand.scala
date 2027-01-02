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
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.TableRows
import wvlet.lang.runner.compat.Sleep
import wvlet.uni.cli.launcher.argument
import wvlet.uni.cli.launcher.command
import wvlet.uni.cli.launcher.option

import scala.collection.immutable.ListMap

/** The commands of `wvlet store`, which look after databases of Wvlet's own storage */
trait WvletStoreCommands extends WvletStoreExpireCommand:
  /** The result of a query on the in-process wvlet engine, with all rows */
  protected def runOnEngine(query: String): QueryResult

  @command(description =
    "Write a table's row changes after a version, or a subscription's, as JSON lines " +
      "or Debezium envelopes, one transaction at a time"
  )
  def changes(
      @argument(description = "The database folder, or its s3://, gs://, or az:// URI")
      database: String,
      @argument(description = "The table: orders, or sales.orders in schema sales")
      table: String,
      @option(prefix = "--from", description = "The last version you already have: read after it")
      from: Option[Long] = None,
      @option(prefix = "--to", description = "The last version to read (default: the latest)")
      to: Option[Long] = None,
      @option(
        prefix = "--subscription",
        description =
          "Read after the version of this subscription, then advance it to the version read"
      )
      subscription: Option[String] = None,
      @option(
        prefix = "--follow",
        description = "With --subscription, keep waiting for new versions and writing their changes"
      )
      follow: Boolean = false,
      @option(
        prefix = "--format",
        description =
          "jsonl (default): one flat object per changed row; debezium: Debezium-style envelopes"
      )
      format: Option[String] = None,
      @option(
        prefix = "--sink",
        description =
          "Send each transaction's changes to an http(s):// webhook or kafka://<servers>/<topic> " +
            "instead of standard output"
      )
      sink: Option[String] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    // Parse the format before opening a sink, which a failure would leave open
    val chosen     = format.map(WvletChangeFormat.of)
    val out        = sink.map(WvletChangeSink.open(_, table))
    val lineFormat = chosen.getOrElse(out.fold(WvletChangeFormat.Jsonl)(_.defaultFormat))
    def run(start: Long, end: Option[Long]): Unit =
      val query  = WvletStoreCommands.changesQuery(database, table, start, end, profile)
      val result = runOnEngine(query)
      WvletCliCommands.throwFirstError(result)
      result
        .lastTableRows
        .foreach { t =>
          // One transaction at a time, so a sink acknowledges whole transactions
          WvletChangeFormat
            .transactions(t.rows)
            .foreach { rows =>
              val lines = WvletChangeFormat.lines(lineFormat, database, table, rows)
              out.fold(println(lines.mkString("\n")))(_.send(lines))
            }
        }
      Console.out.flush()
    try changesLoop(run)
    finally out.foreach(_.close())

    def changesLoop(run: (Long, Option[Long]) => Unit): Unit =
      (from, subscription) match
        case (Some(start), None) if !follow =>
          run(start, to)
        case (None, Some(s)) if to.isEmpty =>
          val feed = WvletChangesFeed(database, table, s, profile)
          // At least once: the cursor moves only after the changes up to `head` are written
          def poll(): Boolean =
            feed
              .pending()
              .map { (cursor, head) =>
                // The range pending() checked, so the advance covers exactly what was written
                run(cursor, Some(head))
                // A PrintStream keeps its errors, such as of a reader that ended
                if out.isEmpty && Console.out.checkError() then
                  throw StatusCode
                    .TASK_FAILED
                    .newException(
                      s"Can't write the changes to standard output, so the subscription ${s} " +
                        "stays where it was"
                    )
                feed.advance(head)
              }
              .isDefined
          poll()
          while follow do
            if !poll() then
              Sleep.sleepMillis(WvletChangesFeed.PollIntervalMillis)
        case _ =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              "wvlet store changes needs --from <version> [--to <version>] or --subscription <name> " +
                "[--follow]: find a version with show versions in <table>"
            )
  end changes

  @command(description = "Compact the log of a database, so that it opens faster")
  def compact(
      @argument(description = "The database folder, or its s3://, gs://, or az:// URI")
      path: String,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit = print(WvletStoreCommands.compact(path, WvletStoreCommands.options(profile)))

  @command(description =
    "Merge the small data files of a table, or of every table, into larger sorted ones"
  )
  def `rewrite-files`(
      @argument(description = "The database folder, or its s3://, gs://, or az:// URI")
      path: String,
      @argument(description = "The table to rewrite (default: every table)")
      table: Option[String] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit = print(WvletStoreCommands.rewriteFiles(path, table, WvletStoreCommands.options(profile)))

  @command(description =
    "Write a read-only Iceberg view of a table under iceberg/<table>/ in the database"
  )
  def `export-iceberg`(
      @argument(description = "The database folder, or its s3://, gs://, or az:// URI")
      path: String,
      @argument(description = "The table to export")
      table: String,
      @option(prefix = "--at", description = "The version to export (default: the latest)")
      at: Option[String] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit = print(
    WvletStoreCommands.exportIceberg(path, table, at, WvletStoreCommands.options(profile))
  )

  @command(description = "Check the log, data files, and checksums of a database")
  def check(
      @argument(description = "The database folder, or its s3://, gs://, or az:// URI")
      path: String,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    val result = WvletStoreCommands.check(path, WvletStoreCommands.options(profile))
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

end WvletStoreCommands

/** `wvlet store` of the npm and Native CLIs */
class WvletStoreCommand(opts: WvletCliGlobalOption) extends WvletStoreCommands:
  override protected def runOnEngine(query: String): QueryResult = WvletCli(opts).runOnWvletEngine(
    query
  )

object WvletStoreCommands:
  /**
    * The query `wvlet store changes` runs: import the database at `database` (with the AWS
    * `profile`) and read `changes(table, from: from[, to: to])`
    */
  def changesQuery(
      database: String,
      table: String,
      from: Long,
      to: Option[Long],
      profile: Option[String]
  ): String =
    // A single-quoted string takes '' for a quote, and a backquoted name any name without `
    def quoted(s: String) = s"'${s.replace("'", "''")}'"
    if table.isEmpty || table.contains('`') || table.split("\\.", -1).exists(_.isEmpty) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"wvlet store changes takes a table name such as orders or sales.orders: ${table}"
        )
    val name        = table.split("\\.").map(p => s"`${p}`").mkString(".")
    val withProfile = profile.fold("")(p => s" with profile: ${quoted(p)}")
    val range       = s"from: ${from}" + to.fold("")(t => s", to: ${t}")
    s"import database ${quoted(database)} as changes_db${withProfile}\n" +
      s"from changes(changes_db.${name}, ${range})"

  /** The store options of `--aws-profile`, an AWS profile as `with profile:` names one */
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
    header +
      reportTable(
        schema.fields.map(f => f.name -> f.ptype.toDataType),
        LogSystemTables.rootRows(w.catalog.root, w.catalog.latest)
      )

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
    ).map(_ -> DataType.StringType)
    val rows = result
      .tables
      .map(r =>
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
    header + reportTable(columns, rows)

  end rewriteFiles

  /** The rows of a report as a box, which ends with a line break */
  private[cli] def reportTable(columns: Seq[(String, DataType)], rows: Seq[Seq[Any]]): String =
    val names = columns.map(_._1)
    TableRows(
      DataType.SchemaType(
        None,
        Name.NoTypeName,
        columns.map((n, t) => NamedType(Name.termName(n), t)).toList
      ),
      rows.map(r => ListMap.from(names.zip(r))),
      rows.size
    ).toPrettyBox() + "\n"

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
      ) // fails with the usual "No Wvlet database" error
    LogCatalogCheck.run(storage, path.stripSuffix("/"))

end WvletStoreCommands
