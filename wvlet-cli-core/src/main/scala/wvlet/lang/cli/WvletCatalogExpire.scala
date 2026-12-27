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

import wvlet.lang.compiler.Name
import wvlet.lang.engine.catalog.lstore.DatabaseStoreOptions
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.Orphans
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.runner.TableRows
import wvlet.uni.cli.launcher.argument
import wvlet.uni.cli.launcher.command
import wvlet.uni.cli.launcher.option

import scala.collection.immutable.ListMap

/**
  * `wvlet catalog expire <database path>` and `wvlet catalog remove-orphans <database path>`,
  * shared by the JVM, npm, and Native CLIs like [[WvletCatalogCompactCommand]]
  */
trait WvletCatalogExpireCommand:

  @command(description =
    "Expire old versions of an L-Store database: delete the files no retained version reads"
  )
  def expire(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      path: String,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit = print(
    WvletCatalogExpireCommand.expire(path, WvletCatalogCompactCommand.options(profile))
  )

  @command(description =
    "Remove the garbage of an L-Store database: files nothing names, stale staged changes, " +
      "and dropped branches, older than 3 days"
  )
  def `remove-orphans`(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      path: String,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit = print(
    WvletCatalogExpireCommand.removeOrphans(path, WvletCatalogCompactCommand.options(profile))
  )

object WvletCatalogExpireCommand:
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
      val rows =
        result
          .tables
          .map(t =>
            ListMap.from(
              columns.map(_._1).zip(Seq(t.table, t.versions.toLong, t.files.toLong, t.bytes))
            )
          )
          .toList
      val relationType = DataType.SchemaType(
        None,
        Name.NoTypeName,
        columns.map((n, t) => NamedType(Name.termName(n), t))
      )
      header + TableRows(relationType, rows, rows.size).toPrettyBox() + "\n"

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

end WvletCatalogExpireCommand
