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
package wvlet.lang.engine.catalog

import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Field
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.Schema
import wvlet.lang.engine.vector.Vec

import scala.util.control.NonFatal

/**
  * information_schema views of an [[EngineCatalog]]. Tables and views live in the `main` schema of
  * the `memory` catalog, the names DuckDB uses for an in-memory database. Column types are Wvlet
  * type names (`long`, `string`, `decimal[15,2]`), the names query results report.
  */
object InformationSchema:

  /**
    * The information_schema view `name` names (qualified by any catalog), if it is one
    *
    * @param listed
    *   the tables that a view lists, by its name; None for all
    */
  def find(
      catalog: EngineCatalog,
      name: String,
      listed: String => Option[String => Boolean]
  ): Option[TableSource] =
    name.toLowerCase.split("\\.").takeRight(2) match
      case Array("information_schema", "schemata") =>
        Some(
          table(
            "schemata",
            Seq("catalog_name" -> PType.Str, "schema_name" -> PType.Str),
            Seq(Seq(EngineCatalog.CatalogName, EngineCatalog.SchemaName))
          )
        )
      case Array("information_schema", "tables") =>
        val isListed = listed("tables").getOrElse(_ => true)
        val rows     =
          catalog
            .registeredTables
            .filter(t => isListed(t.name))
            .map { t =>
              qualified(t.name) :+ (
                if t.isInstanceOf[ViewSource] then
                  "VIEW"
                else
                  "BASE TABLE"
              )
            } ++
            catalog
              .views
              .collect {
                case (v, _) if isListed(v) =>
                  qualified(v) :+ "VIEW"
              }
        Some(
          table(
            "tables",
            Seq(
              "table_catalog" -> PType.Str,
              "table_schema"  -> PType.Str,
              "table_name"    -> PType.Str,
              "table_type"    -> PType.Str
            ),
            rows
          )
        )
      case Array("information_schema", "columns") =>
        Some(
          table(
            "columns",
            columnFields,
            columnRows(catalog, listed("columns").getOrElse(_ => true))
          )
        )
      case _ =>
        None

  private def qualified(name: String): Seq[Any] = Seq(
    EngineCatalog.CatalogName,
    EngineCatalog.SchemaName,
    name
  )

  private val columnFields = Seq(
    "table_catalog"    -> PType.Str,
    "table_schema"     -> PType.Str,
    "table_name"       -> PType.Str,
    "column_name"      -> PType.Str,
    "ordinal_position" -> PType.Int64,
    "is_nullable"      -> PType.Str,
    "data_type"        -> PType.Str
  )

  private def columnRows(catalog: EngineCatalog, isListed: String => Boolean): Seq[Seq[Any]] =
    val tableColumns = catalog
      .registeredTables
      .filter(t => isListed(t.name))
      .flatMap { src =>
        // A table whose schema can't be read (e.g. a deleted file) is listed without columns
        try
          Some(src.name -> src.schema.fields.map(f => f.name -> f.ptype.toDataType.wvExpr))
        catch
          case NonFatal(_) =>
            None
      }
    (tableColumns ++ catalog.views.filter((v, _) => isListed(v))).flatMap { (t, cols) =>
      cols
        .zipWithIndex
        .map { case ((c, tpe), i) =>
          qualified(t) ++ Seq(c, (i + 1).toLong, "YES", tpe)
        }
    }

  private def table(name: String, fields: Seq[(String, PType)], rows: Seq[Seq[Any]]): TableSource =
    val schema = Schema(fields.map((n, t) => Field(n, t)).toIndexedSeq)
    val batch  = Batch(
      fields.indices.map(i => Vec.fromValues(fields(i)._2, rows.map(_(i)))).toArray,
      rows.size
    )
    MemTable(name, schema, Seq(batch))

end InformationSchema
