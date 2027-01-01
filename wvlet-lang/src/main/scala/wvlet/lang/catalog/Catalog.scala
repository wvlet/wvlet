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
package wvlet.lang.catalog

import wvlet.uni.log.LogSupport
import wvlet.lang.model.expr.*
import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.model.DataType
import Catalog.*
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Name
import wvlet.uni.weaver.Weaver
import wvlet.uni.weaver.codec.PrimitiveWeaver.given

import java.lang.invoke.MethodHandles.loop

/**
  * connector -> catalog* -> schema* -> table* -> column*
  *   - catalog
  *   - schema
  *   - table
  *   - column
  */
trait Catalog extends LogSupport:
  def dbType: DBType
  def catalogName: String

  /**
    * The database that names without a catalog part resolve in now, when it isn't this catalog: the
    * one that `use database` of this client chose on the in-process engine
    */
  def currentDatabase: Option[String]

  /**
    * The catalog of a database imported on the in-process engine, by any client of it. The compiler
    * knows only those that its own client imported
    */
  def database(name: String): Option[Catalog]

  def listSchemaNames: Seq[String]
  def listSchemas: Seq[Catalog.TableSchema]
  def getSchema(schemaName: String): Catalog.TableSchema
  def schemaExists(schemaName: String): Boolean
  def createSchema(schemaName: Catalog.TableSchema, createMode: Catalog.CreateMode): Unit

  def listTableNames(schemaName: String): Seq[String]

  /** The table names as they are now, from a catalog that otherwise caches them */
  def listCurrentTableNames(schemaName: String): Seq[String] = listTableNames(schemaName)

  def listTables(schemaName: String): Seq[Catalog.TableDef]
  def findTable(schemaName: String, tableName: String): Option[Catalog.TableDef]

  /**
    * The table a reference names, with `defaultSchema` for an unqualified name. The catalog part is
    * ignored by default; a catalog that also serves other catalogs' tables (e.g. the wvlet engine's
    * built-in `tpch` catalog) overrides this
    */
  def findTable(tableName: TableName, defaultSchema: String): Option[Catalog.TableDef] = findTable(
    tableName.schema.getOrElse(defaultSchema),
    tableName.name
  )

  /**
    * The table a reference names at a pinned version (`from t at version 120`). By default, the
    * latest shape: a catalog that keeps versions overrides this
    */
  def findTableAt(
      tableName: TableName,
      defaultSchema: String,
      pin: wvlet.lang.model.plan.TablePin
  ): Option[Catalog.TableDef] = findTable(tableName, defaultSchema)

  /**
    * The schema of the data file, folder, or glob that `from '<path>'` names, when the engine of
    * this catalog reads it itself and can tell its columns without reading its rows. The default
    * knows none
    */
  def findFileSchema(path: String): Option[SchemaType] = None

  /**
    * The schema of the remote file or table at `path`, which this sends requests for. Only a
    * compiler with [[wvlet.lang.compiler.CompilerOptions.typeRemoteFiles]] asks. The default knows
    * none
    */
  def findRemoteFileSchema(path: String): Option[SchemaType] = None

  /**
    * Names of other catalogs whose tables this catalog also resolves, e.g. the wvlet engine's
    * built-in `tpch` and `tpcds`. None by default
    */
  def builtInCatalogNames: Seq[String] = Nil

  /** The catalog of a name in [[builtInCatalogNames]], for listing its schemas and tables */
  def builtInCatalog(name: String): Option[Catalog] = None

  /**
    * The table with this schema and name, in this catalog or the one that the name gives. None also
    * for a catalog that this one can't ask
    */
  def getTable(tableName: TableName): Option[Catalog.TableDef] =
    tableName.catalog match
      case c if c.forall(_.equalsIgnoreCase(catalogName)) =>
        if tableName.schema.isDefined then
          findTable(tableName.schema.get, tableName.name)
        else
          None
      case _ =>
        None

  def getTable(schemaName: String, tableName: String): Catalog.TableDef
  def tableExists(schemaName: String, tableName: String): Boolean
  def createTable(tableName: Catalog.TableDef, createMode: Catalog.CreateMode): Unit

  def findTableFromQName(contextDatabase: String, qname: NameExpr): Option[Catalog.TableDef] =
    qname.fullName.split(".").toList match
      case catalog :: schema :: tbl :: Nil =>
        if catalog == catalogName then
          findTable(schema, tbl)
        else
          None
      case schema :: tbl :: Nil =>
        findTable(schema, tbl)
      case _ =>
        findTable(contextDatabase, qname.toString)

  def listFunctions: Seq[SQLFunction]

  def updateColumns(schemaName: String, tableName: String, columns: Seq[Catalog.TableColumn]): Unit
  def updateTableProperties(
      schemaName: String,
      tableName: String,
      properties: Map[String, Any]
  ): Unit

  def updateDatabaseProperties(schemaName: String, properties: Map[String, Any]): Unit

end Catalog

object Catalog:
  /**
    * A schema is a collection of tables
    *
    * @param name
    * @param description
    * @param metadata
    */
  case class TableSchema(
      catalog: Option[String],
      name: String,
      description: String = "",
      properties: Map[String, Any] = Map.empty
  )

  case class TableName(catalog: Option[String], schema: Option[String], name: String):
    if catalog.nonEmpty then
      require(
        schema.nonEmpty,
        s"Schema must be specified if catalog is specified: ${catalog.get}.???.${name}"
      )

    override def toString: String = fullName
    def qName: List[String]       =
      (catalog, schema) match
        case (Some(c), Some(s)) =>
          List(c, s, name)
        case (None, Some(s)) =>
          List(s, name)
        case _ =>
          List(name)

    def fullName: String =
      // Quote the catalog and schema names if they contain special characters
      qName.mkString(".")

    /** The name as SQL for `dbType` writes it, without a catalog for databases that have none */
    def in(dbType: DBType): TableName =
      if dbType.supportCatalogNames then
        this
      else
        copy(catalog = None)

    def toExpr: NameExpr =
      def loop(prefix: String, rest: List[String]): NameExpr =
        val qual = NameExpr.fromString(prefix)
        if rest.isEmpty then
          qual
        else
          DotRef(qual, loop(rest.head, rest.tail), DataType.NoType, Span.NoSpan)
      val q = qName
      loop(q.head, q.tail)

  end TableName

  object TableName:
    def apply(s: String): TableName = parse(s)
    def parse(s: String): TableName =
      s.split("\\.").toList match
        case tbl :: Nil =>
          TableName(None, None, tbl)
        case sc :: tbl :: Nil =>
          TableName(None, Some(sc), tbl)
        case ct :: sc :: tbl :: Nil =>
          TableName(Some(ct), Some(sc), tbl)
        case _ =>
          throw StatusCode.SYNTAX_ERROR.newException(s"Invalid table name: ${s}")

  /**
    * Table and its column definition
    * @param schema
    * @param name
    * @param columns
    * @param description
    * @param properties
    */
  case class TableDef(
      tableName: TableName,
      columns: Seq[TableColumn],
      description: String = "",
      properties: Map[String, Any] = Map.empty
  ):
    def fullName: String       = tableName.fullName
    def name: String           = tableName.name
    def schema: Option[String] = tableName.schema

    lazy val schemaType: SchemaType =
      val fields = columns.map { c =>
        NamedType(Name.termName(c.name), c.dataType)
      }
      SchemaType(
        // TODO resolve parent schema catalog types
        None,
        Name.typeName(name),
        fields.toList
      )

    def column(name: String): TableColumn = columns
      .find(_.name == name)
      .getOrElse {
        throw StatusCode
          .COLUMN_NOT_FOUND
          .newException(s"Column ${name} is not found in ${fullName}")
      }

  case class TableColumn(name: String, dataType: DataType, properties: Map[String, Any] = Map.empty)

  /**
    * Weavers derived where DataType's string codec is in scope, so that JSON/MessagePack
    * serialization of table metadata preserves concrete column types (#1891)
    */
  given tableColumnWeaver: Weaver[TableColumn] = Weaver.of[TableColumn]
  given tableDefWeaver: Weaver[TableDef]       = Weaver.of[TableDef]

  sealed trait CreateMode

  object CreateMode:
    object CREATE_IF_NOT_EXISTS extends CreateMode
    object FAIL_IF_EXISTS       extends CreateMode

end Catalog
