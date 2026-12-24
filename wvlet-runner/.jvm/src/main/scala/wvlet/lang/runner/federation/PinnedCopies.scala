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
package wvlet.lang.runner.federation

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.analyzer.AccessCheck
import wvlet.lang.model.DataType

import java.nio.charset.StandardCharsets

/**
  * Temporary copies of a pinned model's inputs (step 2 of the delivery ladder): an input over the
  * inline limits is copied into a statement-scoped table on the model's connector, which the
  * model's query reads in place of the input. Tables are named `_wv_copy_<id>` and their columns
  * `c1`, `c2`, …, all unquoted so that every dialect folds them the same way in the `create`, the
  * `insert`, and the read; the alias around the read names the columns as the input does
  */
object PinnedCopies:

  /** The rows a copy may hold, unless the connector sets `copyMaxRows` */
  val DefaultMaxRows: Int = 1000000

  /** Whether a dialect takes copies only with a `stagingSchema` (DuckDB always takes them) */
  def needsStagingSchema(dbType: DBType): Boolean =
    dbType == DBType.Trino || dbType == DBType.Snowflake

  /** Whether a dialect can take copies at all */
  def takesCopies(dbType: DBType): Boolean = dbType == DBType.DuckDB || needsStagingSchema(dbType)

  /**
    * The name of a copy, in `stagingSchema` (`<schema>` or `<catalog>.<schema>`, as the connector
    * spells it) when given, else in the connector's current schema
    */
  def tableName(stagingSchema: Option[String], id: String): String =
    val table = s"${AccessCheck.PinnedCopyPrefix}${id.toLowerCase}"
    stagingSchema.map(s => s"${s}.${table}").getOrElse(table)

  /**
    * `create table` for a copy with the columns' types in a dialect, or None for a type without one
    */
  def createTable(dbType: DBType, table: String, types: Seq[DataType]): Option[String] =
    val columns = types.map(t => FederationShipping.sqlType(dbType, t))
    Option.when(columns.nonEmpty && columns.forall(_.isDefined))(
      columns
        .flatten
        .zipWithIndex
        .map((tpe, i) => s"c${i + 1} ${tpe}")
        .mkString(s"create table ${table} (", ", ", ")")
    )

  /** The relation reading a copy, to be aliased with the input's column names */
  def read(table: String): String = s"(select * from ${table})"

  def dropTable(table: String): String = s"drop table if exists ${table}"

  /**
    * `insert` statements loading `rows` into a copy, rendered as they are consumed, each holding at
    * most `maxRows` rows and, unless a single row is larger, `maxBytes` bytes of SQL text: the
    * connector's inline limits, as each is one query's text. Fails when a value can't be written as
    * a literal of its column's type
    */
  def inserts(
      dbType: DBType,
      table: String,
      types: Seq[DataType],
      rows: Seq[IndexedSeq[Any]],
      maxRows: Int,
      maxBytes: Int
  ): Iterator[String] =
    def insert(batch: Seq[IndexedSeq[Any]]): List[String] =
      val values = FederationShipping
        .render(dbType, types, batch)
        .getOrElse(
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"A value can't be written as a ${dbType} literal of its column's type (${types
                  .mkString(", ")})"
            )
        )
      val sql = s"insert into ${table} select * from ${values} as _wv_rows"
      if batch.size > 1 && sql.getBytes(StandardCharsets.UTF_8).length > maxBytes then
        val (a, b) = batch.splitAt(batch.size / 2)
        insert(a) ++ insert(b)
      else
        List(sql)
    rows.grouped(math.max(1, maxRows)).flatMap(insert)

end PinnedCopies
