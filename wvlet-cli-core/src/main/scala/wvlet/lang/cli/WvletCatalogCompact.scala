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
import wvlet.lang.engine.catalog.lstore.LogSystemTables
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.vector.PType
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.runner.TableRows
import wvlet.uni.cli.launcher.argument
import wvlet.uni.cli.launcher.command

import scala.collection.immutable.ListMap

/**
  * `wvlet catalog compact <database path>`, shared by the JVM, npm, and Native CLIs: the JVM
  * `catalog` group mixes it in, and npm and Native register [[WvletCatalogCoreCommand]]
  */
trait WvletCatalogCompactCommand:

  @command(description = "Compact an L-Store database: move file statistics into a root")
  def compact(
      @argument(description = "The L-Store database folder")
      path: String
  ): Unit = print(WvletCatalogCompactCommand.compact(path))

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
      schema
        .fields
        .map { f =>
          val t =
            if f.ptype == PType.Int64 then
              DataType.LongType
            else
              DataType.StringType
          NamedType(Name.termName(f.name), t)
        }
        .toList
    )
    header + TableRows(relationType, rows, rows.size).toPrettyBox() + "\n"

  end compact

end WvletCatalogCompactCommand

/** The `wvlet catalog` group of the npm and Native CLIs: `compact` only */
class WvletCatalogCoreCommand(opts: WvletCliGlobalOption) extends WvletCatalogCompactCommand:
  @command(description = "Show the usage of catalog commands", isDefault = true)
  def help: Unit = println(
    "Usage: wvlet catalog compact <database path> (catalog import and diff are in the JVM CLI)"
  )
