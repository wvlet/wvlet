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
package wvlet.lang.runner

import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.connector.QueryResult
import wvlet.lang.compiler.connector.SqlConnector
import wvlet.lang.compiler.parser.DataTypeParser
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.model.DataType.UnresolvedType
import wvlet.lang.model.plan.Relation
import wvlet.lang.runner.connector.SqlFileExport
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*
import wvlet.uni.weaver.Weaver
import wvlet.uni.weaver.codec.PrimitiveWeaver.given

import scala.collection.immutable.ListMap
import scala.util.Try

/**
  * Stages as SQL statements on a [[SqlConnector]] (DuckDB or Trino), which needs no JDBC. Rows are
  * the same as those of the JVM's connector for the same engine
  */
private[runner] class SqlConnectorStageEngine(override val dbType: DBType, connector: SqlConnector)
    extends SqlStageEngine:

  private def run(sql: String): QueryResult =
    connector.execute(sql)(using QueryProgressMonitor.noOp)

  override protected def execute(sql: String): Unit = run(sql)

  // DuckDB runs the statement inside submit, so a handle can cancel only Trino's queries
  private def awaitWith(sql: String, hooks: StatementHooks): QueryResult =
    val handle = connector.submit(sql)(using QueryProgressMonitor.noOp)
    try
      hooks.register(() => handle.cancel())
      handle.await()
    finally
      hooks.deregister()
      handle.close()

  override protected def executeCancellable(sql: String, hooks: StatementHooks): Unit = awaitWith(
    sql,
    hooks
  )

  override protected def queryColumns(sql: String, hooks: StatementHooks): List[String] =
    awaitWith(SqlConnector.columnsQuery(sql), hooks).columns.map(_.name.name).toList

  override def query(query: Relation, rowLimit: Int)(using ctx: Context): TableRows =
    queryRows(GenSQL.generateSQLFromRelation(query, addHeader = false).sql, rowLimit)(using
      ctx.queryProgressMonitor
    )

  private[runner] def queryRows(sql: String, rowLimit: Int)(using QueryProgressMonitor): TableRows =
    if dbType == DBType.DuckDB then
      val (columns, rows) = duckDBRows(sql)
      val fields          = columns.map(c =>
        NamedType(
          Name.termName(c.name),
          Try(DataTypeParser.parseResultType(c.typeName)).getOrElse(UnresolvedType(c.typeName))
        )
      )
      TableRows.ofPositional(
        SchemaType(None, Name.NoTypeName, fields.toList),
        rows.iterator.take(rowLimit).toList,
        rows.size,
        valueSource = ValueSource.Jdbc
      )
    else
      TableRows.fromCrossPlatformResult(connector.execute(sql), rowLimit)

  override protected def queryJsonRows(sql: String): List[String] =
    if dbType == DBType.DuckDB then
      val (columns, rows) = duckDBRows(sql)(using QueryProgressMonitor.noOp)
      rows.map(r => toJson(columns.map(_.name).zip(r))).toList
    else
      val result = run(sql)
      val names  = result.columns.map(_.name.name)
      result.rows.map(r => toJson(names.zip(r.values.map(_.orNull)))).toList

  private def toJson(row: Seq[(String, Any)]): String = summon[Weaver[ListMap[String, Any]]].toJson(
    ListMap.from(row)
  )

  /**
    * The rows with the column types that DuckDB reports. The result reader of Node.js knows only a
    * few types, so the others are read as text
    */
  private def duckDBRows(sql: String)(using
      QueryProgressMonitor
  ): (Seq[DuckDBColumn], Seq[IndexedSeq[Any]]) =
    val columns = run(s"describe ${sql}")
      .rows
      .map(r => DuckDBColumn(r.values(0).getOrElse(""), r.values(1).getOrElse("")))
    val names  = columns.indices.map(i => s"c${i}")
    val select = columns.zip(names).map((c, n) => s"${c.readAs(n)} as ${n}").mkString(", ")
    val result = connector.execute(
      s"select ${select} from (\n${sql}\n) as t(${names.mkString(", ")})"
    )
    (
      columns,
      result
        .rows
        .map(r => columns.zip(r.values).map((c, v) => v.map(c.valueOf).orNull).toIndexedSeq)
    )

  override def activationSource(using Context): ActivationSource =
    new ActivationSource:
      override def jsonRows(table: String, limit: Int): List[String] = queryJsonRows(
        s"""select * from "${table}" limit ${limit}"""
      )

      override def exportToFile(table: String, path: String, format: String): Unit =
        if dbType.supportSaveAsFile then
          run(FlowStageEngine.copyToFileSQL(table, path, format))
        else
          SqlFileExport.write(
            connector,
            s"""select * from "${table}"""",
            path,
            FlowStageEngine.fileWriterOptions(format)
          )(using QueryProgressMonitor.noOp)

end SqlConnectorStageEngine

/** A column of a DuckDB query, read as text and converted to what the JVM's JDBC reader returns */
private[runner] case class DuckDBColumn(name: String, typeName: String):
  import DuckDBColumn.*

  // The values of a nested type are JSON text
  private val isNested: Boolean = typeName.endsWith("]") || typeName.startsWith("MAP(")

  def readAs(column: String): String =
    if isNested then
      // JDBC gives the decimals and large integers of a list as text, and widens its floats
      val elements =
        if composedType.findFirstIn(typeName).isDefined then
          column
        else
          s"cast(${column} as ${floatType.replaceAllIn(
              textNumberType.replaceAllIn(typeName, "VARCHAR"),
              "DOUBLE"
            )})"
      s"cast(to_json(${elements}) as varchar)"
    else if typeName == "FLOAT" then
      // JDBC widens it too, so that 0.1::real is 0.10000000149011612
      s"cast(${column} as double)"
    else if typeName == "TIMESTAMP WITH TIME ZONE" then
      // The local time, as JDBC gives it
      s"cast(cast(${column} as timestamp) as varchar)"
    else if plainTypes.contains(typeName) then
      column
    else
      s"cast(${column} as varchar)"

  def valueOf(text: String): Any =
    typeName match
      case _ if isNested =>
        // JSON.parse accepts no scalar at the top level, such as a null list
        JSON.parse(s"[${text}]") match
          case JSONArray(values) =>
            values.headOption.map(anyOf(typeName, _)).orNull
          case other =>
            other.toJSON
      case "BOOLEAN" =>
        text.toBoolean
      case t if integerTypes.contains(t) =>
        text.toLong
      case "FLOAT" | "DOUBLE" =>
        text.toDouble
      case t if t.startsWith("TIMESTAMP") =>
        timestampOf(text)
      case _ =>
        text

end DuckDBColumn

private[runner] object DuckDBColumn:
  private val integerTypes = Set(
    "TINYINT",
    "SMALLINT",
    "INTEGER",
    "BIGINT",
    "UTINYINT",
    "USMALLINT",
    "UINTEGER"
  )

  private val plainTypes = integerTypes ++ Set("BOOLEAN", "DOUBLE", "VARCHAR")

  // Types whose names hold names of the user
  private val composedType   = "STRUCT\\(|UNION\\(|ENUM\\(".r
  private val textNumberType = "DECIMAL\\(\\d+,\\d+\\)|\\bU?HUGEINT\\b|\\bUBIGINT\\b".r
  private val floatType      = "\\bFLOAT\\b".r

  // As java.sql.Timestamp prints it
  private def timestampOf(text: String): String =
    // None in infinity
    val end = text.lastIndexWhere(_.isDigit) + 1
    if text.contains('.') || end == 0 then
      text
    else
      // Before the era of a year BC
      s"${text.take(end)}.0${text.drop(end)}"

  private def elementTypeOf(typeName: String): String =
    if typeName.endsWith("]") then
      typeName.substring(0, typeName.lastIndexOf('['))
    else
      ""

  /** The type of the values of `MAP(K, V)` */
  private def mapValueTypeOf(typeName: String): String =
    if typeName.startsWith("MAP(") && typeName.endsWith(")") then
      val body  = typeName.substring(4, typeName.length - 1)
      var depth = 0
      val comma = body.indexWhere { c =>
        if c == '(' then
          depth += 1
        else if c == ')' then
          depth -= 1
        c == ',' && depth == 0
      }
      body.substring(comma + 1).trim
    else
      ""

  private def anyOf(typeName: String, v: JSONValue): Any =
    v match
      case JSONObject(values) =>
        val valueType = mapValueTypeOf(typeName)
        ListMap.from(values.map((k, x) => k -> anyOf(valueType, x)))
      case JSONArray(values) =>
        val elementType = elementTypeOf(typeName)
        values.map(anyOf(elementType, _))
      case JSONString(s) if typeName.startsWith("TIMESTAMP") =>
        timestampOf(s)
      case JSONString(s) =>
        s
      case JSONLong(n) =>
        n
      case JSONDouble(d) =>
        d
      case JSONBoolean(b) =>
        b
      case _ =>
        null

end DuckDBColumn
