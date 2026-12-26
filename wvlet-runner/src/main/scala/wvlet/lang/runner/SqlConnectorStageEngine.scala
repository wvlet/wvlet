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
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.connector.QueryResult
import wvlet.lang.compiler.connector.SqlConnector
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.model.plan.Relation
import wvlet.lang.runner.connector.SqlFileExport
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*
import wvlet.uni.weaver.Weaver
import wvlet.uni.weaver.codec.PrimitiveWeaver.given

import scala.collection.immutable.ListMap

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
    awaitWith(s"select * from (\n${sql}\n) as __wv_columns limit 0", hooks)
      .columns
      .map(_.name.name)
      .toList

  override def query(query: Relation, rowLimit: Int)(using ctx: Context): TableRows =
    val sql = GenSQL.generateSQLFromRelation(query, addHeader = false).sql
    TableRows.fromCrossPlatformResult(
      connector.execute(sql)(using ctx.queryProgressMonitor),
      rowLimit
    )

  override protected def queryJsonRows(sql: String): List[String] =
    if dbType == DBType.DuckDB then
      duckDBJsonRows(sql)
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
  private def duckDBJsonRows(sql: String): List[String] =
    val columns = run(s"describe ${sql}")
      .rows
      .map(r => DuckDBColumn(r.values(0).getOrElse(""), r.values(1).getOrElse("")))
    val names  = columns.indices.map(i => s"c${i}")
    val select = columns.zip(names).map((c, n) => s"${c.readAs(n)} as ${n}").mkString(", ")
    run(s"select ${select} from (\n${sql}\n) as t(${names.mkString(", ")})")
      .rows
      .map(r => toJson(columns.zip(r.values).map((c, v) => c.name -> v.map(c.valueOf).orNull)))
      .toList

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
      s"cast(to_json(${column}) as varchar)"
    else if typeName == "FLOAT" then
      // JDBC widens it too, so that 0.1::real is 0.10000000149011612
      s"cast(${column} as double)"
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
            values.headOption.map(anyOf).orNull
          case other =>
            other.toJSON
      case "BOOLEAN" =>
        text.toBoolean
      case t if integerTypes.contains(t) =>
        text.toLong
      case "FLOAT" | "DOUBLE" =>
        text.toDouble
      case "TIMESTAMP" if !text.contains('.') =>
        s"${text}.0"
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

  private def anyOf(v: JSONValue): Any =
    v match
      case JSONObject(values) =>
        ListMap.from(values.map((k, x) => k -> anyOf(x)))
      case JSONArray(values) =>
        values.map(anyOf)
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
