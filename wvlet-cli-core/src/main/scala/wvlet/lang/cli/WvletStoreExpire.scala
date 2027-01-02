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

import wvlet.lang.engine.catalog.lstore.DatabaseStoreOptions
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.Orphans
import wvlet.lang.model.DataType
import wvlet.uni.cli.launcher.argument
import wvlet.uni.cli.launcher.command
import wvlet.uni.cli.launcher.option

/**
  * `wvlet store expire <database path>` and `wvlet store remove-orphans <database path>`, shared by
  * the JVM, npm, and Native CLIs like [[WvletStoreCommands]]
  */
trait WvletStoreExpireCommand:

  @command(description =
    "Delete the versions of a database older than it keeps, and their files. It keeps 7 days, " +
      "unless `call set_retention(...)` in a query set another limit"
  )
  def expire(
      @argument(description = "The database folder, or its s3://, gs://, or az:// URI")
      path: String,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit = print(WvletStoreExpireCommand.expire(path, WvletStoreCommands.options(profile)))

  @command(description =
    "Delete leftovers older than 3 days: files that no version uses, changes that were never " +
      "committed, and dropped branches"
  )
  def `remove-orphans`(
      @argument(description = "The database folder, or its s3://, gs://, or az:// URI")
      path: String,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit = print(WvletStoreExpireCommand.removeOrphans(path, WvletStoreCommands.options(profile)))

object WvletStoreExpireCommand:
  /**
    * Expires the versions of the L-Store database at `path` that its retention policy no longer
    * keeps, and returns the report: the new floor and, per table, the versions expired and the
    * files and bytes deleted
    */
  def expire(path: String, options: DatabaseStoreOptions = DatabaseStoreOptions.default): String =
    val root   = path.stripSuffix("/")
    val w      = new LogWarehouse(root, LogWarehouse.open(root, options))
    val result = w.expireNow()
    val policy = w.catalog.retention.policy
    val header =
      s"Expired ${path} (keeping ${policy}): the oldest readable version is ${result.floor}; " +
        s"deleted ${result.files} files (${result.bytes} bytes), ${result.partitionSets} " +
        s"partition sets, and ${result.logBatches} log batches\n${orphanLine(result.orphans)}"
    if result.tables.isEmpty then
      header
    else
      val columns = List(
        "table"    -> DataType.StringType,
        "versions" -> DataType.LongType,
        "files"    -> DataType.LongType,
        "bytes"    -> DataType.LongType
      )
      val rows = result.tables.map(t => List(t.table, t.versions.toLong, t.files.toLong, t.bytes))
      header + WvletStoreCommands.reportTable(columns, rows)

  end expire

  /** Removes the garbage of the L-Store database at `path` and returns the report */
  def removeOrphans(
      path: String,
      options: DatabaseStoreOptions = DatabaseStoreOptions.default
  ): String =
    val root = path.stripSuffix("/")
    val w    = new LogWarehouse(root, LogWarehouse.open(root, options))
    s"Removed the garbage of ${path}: ${orphanLine(w.removeOrphansNow())}"

  private def orphanLine(o: Orphans): String =
    s"deleted ${o.files} orphan files (${o.bytes} bytes), discarded ${o.staging} stale staged " +
      s"changesets, and removed ${o.branches} dropped branches\n"

end WvletStoreExpireCommand
