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
import wvlet.lang.engine.catalog.lstore.LogCatalog
import wvlet.lang.engine.catalog.lstore.LogCatalogCheck
import wvlet.lang.lstore.LocalLogStorage
import wvlet.lang.engine.catalog.lstore.LogSystemTables
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.runner.TableRows
import wvlet.uni.cli.launcher.argument
import wvlet.uni.cli.launcher.command

import scala.collection.immutable.ListMap

/**
  * `wvlet catalog compact <database path>` and `wvlet catalog check <database path>`, shared by the
  * JVM, npm, and Native CLIs: the JVM `catalog` group mixes it in, and npm and Native register
  * [[WvletCatalogCoreCommand]]
  */
trait WvletCatalogCompactCommand:

  @command(description = "Compact an L-Store database: move file statistics into a root")
  def compact(
      @argument(description = "The L-Store database folder")
      path: String
  ): Unit = print(WvletCatalogCompactCommand.compact(path))

  @command(description =
    "Check an L-Store database: log checksums, data files and their checksums, and roots"
  )
  def check(
      @argument(description = "The L-Store database folder")
      path: String
  ): Unit =
    val result = WvletCatalogCompactCommand.check(path)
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
  /**
    * Compacts the L-Store database at `path` at its latest version, and returns the report: the
    * root's version, the tables rewritten, and the rows of `system.roots`
    */
  def compact(path: String): String =
    val root   = path.stripSuffix("/")
    val w      = new LogWarehouse(root, LogWarehouse.open(root))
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
    * Checks the L-Store database at `path`, every branch; reads only. It reads the storage without
    * opening the catalog, so a damaged log is reported rather than failing the open
    */
  def check(path: String): CatalogCheck =
    val storage = LocalLogStorage(path.stripSuffix("/"))
    if !LogCatalog.exists(storage) then
      LogWarehouse.open(path.stripSuffix("/")) // fails with the usual "No L-Store database" error
    LogCatalogCheck.run(storage)

end WvletCatalogCompactCommand

/**
  * The `wvlet catalog` group of the npm and Native CLIs: `compact`, `check`, `expire`, and
  * `remove-orphans`
  */
class WvletCatalogCoreCommand(opts: WvletCliGlobalOption)
    extends WvletCatalogCompactCommand
    with WvletCatalogExpireCommand:
  @command(description = "Show the usage of catalog commands", isDefault = true)
  def help: Unit = println(
    "Usage: wvlet catalog (compact|check|expire|remove-orphans) <database path> (catalog import and diff are in the JVM CLI)"
  )
