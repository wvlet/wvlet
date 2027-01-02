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
  * information_schema views of an [[EngineCatalog]]. A table named without a schema is in the
  * default schema of the catalog's owner (`main` unless set), and one named without a catalog in
  * catalog `memory`, the names DuckDB uses for an in-memory database. Column types are Wvlet type
  * names (`long`, `string`, `decimal[15,2]`), the names query results report.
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
            schemas(catalog, listed)
          )
        )
      case Array("information_schema", "tables") =>
        val isListed = listed("tables").getOrElse(_ => true)
        val rows     =
          catalog
            .registeredTables
            .filter(t => isListed(t.name))
            .map { t =>
              qualified(catalog, t.name) :+ (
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
                  qualifiedView(catalog, v) :+ "VIEW"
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

  private def defaultSchema(catalog: EngineCatalog): String =
    catalog.ownerCatalog.fold(EngineCatalog.SchemaName)(_._2)

  /** The catalog, schema, and table of a table's key: `t`, `s.t`, or `c.s.t` */
  private def qualified(catalog: EngineCatalog, key: String): Seq[String] =
    key.split("\\.", -1).toSeq match
      case Seq(t) =>
        Seq(EngineCatalog.CatalogName, defaultSchema(catalog), t)
      case Seq(s, t) =>
        Seq(EngineCatalog.CatalogName, s, t)
      // A nested namespace of a hosted catalog has dots
      case parts =>
        Seq(parts.head, parts.slice(1, parts.size - 1).mkString("."), parts.last)

  /** The names of a view that the owner lists: its package, which may have dots, is its schema */
  private def qualifiedView(catalog: EngineCatalog, name: String): Seq[String] =
    name.lastIndexOf('.') match
      case -1 =>
        qualified(catalog, name)
      case i =>
        Seq(EngineCatalog.CatalogName, name.take(i), name.drop(i + 1))

  /**
    * The default schema, which the JDBC driver expects first, the schemas of the listed tables and,
    * when all tables are listed, those without tables
    */
  private def schemas(
      catalog: EngineCatalog,
      listed: String => Option[String => Boolean]
  ): Seq[Seq[String]] =
    val filter   = listed("tables")
    val isListed = filter.getOrElse(_ => true)
    val ofTables =
      catalog.registeredTables.map(_.name).filter(isListed).map(qualified(catalog, _)) ++
        catalog.views.map(_._1).filter(isListed).map(qualifiedView(catalog, _))
    // A principal with grants would learn the names of hidden schemas from the owner's list
    val others =
      if filter.isDefined then
        Nil
      else
        catalog.ownerSchemas.map((c, s) => Seq(c.getOrElse(EngineCatalog.CatalogName), s))
    (Seq(EngineCatalog.CatalogName, defaultSchema(catalog)) +: (ofTables.map(_.take(2)) ++ others))
      .distinctBy(_.map(_.toLowerCase))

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
          Some(
            qualified(catalog, src.name) ->
              src.schema.fields.map(f => f.name -> f.ptype.toDataType.wvExpr)
          )
        catch
          case NonFatal(_) =>
            None
      }
    val viewColumns = catalog
      .views
      .collect {
        case (v, cols) if isListed(v) =>
          qualifiedView(catalog, v) -> cols
      }
    (tableColumns ++ viewColumns).flatMap { (names, cols) =>
      cols
        .zipWithIndex
        .map { case ((c, tpe), i) =>
          names ++ Seq(c, (i + 1).toLong, "YES", tpe)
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
