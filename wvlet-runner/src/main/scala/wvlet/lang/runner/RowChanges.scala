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

import wvlet.lang.compiler.codegen.KeyFilterSQL.quoted
import wvlet.lang.compiler.pipeline.ContextWindow
import wvlet.lang.compiler.pipeline.IncrementalSources
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.plan.FileRef
import wvlet.lang.model.plan.FileScan
import wvlet.lang.model.plan.RawSQL
import wvlet.lang.model.plan.Relation
import wvlet.lang.model.plan.TableFunctionCall
import wvlet.lang.model.plan.TableRef
import wvlet.lang.model.plan.TableScan
import wvlet.lang.model.plan.WithQuery

import scala.collection.mutable

/**
  * How the rows of a model's query differ from those of its built table, in the columns that both
  * have with the same type
  *
  * @param key
  *   The columns that match rows, or Nil when only whole rows are compared, which finds no changed
  *   row
  * @param examples
  *   A few rows that differ, as lines of text
  * @param reads
  *   The tables and files that the comparison read
  * @param skipped
  *   Columns that both have with different types, whose values weren't compared
  * @param volatileCall
  *   A call in the query whose value differs from run to run, so its rows may too
  */
case class RowChanges(
    before: Long,
    after: Long,
    added: Long,
    removed: Long,
    changed: Long,
    key: List[String] = Nil,
    examples: List[String] = Nil,
    reads: List[String] = Nil,
    skipped: List[String] = Nil,
    volatileCall: Option[String] = None
):
  def isEmpty: Boolean = added == 0 && removed == 0 && changed == 0

object RowChanges:
  private val MaxExamples = 3

  /** What a query reads by name, and its first call whose value differs from run to run */
  def readsOf(query: Relation): (List[String], Option[String]) =
    val reads = mutable.LinkedHashSet.empty[String]
    val ctes  = mutable.Set.empty[String]
    query.traverse {
      case t: TableScan =>
        reads += t.name.fullName
      case t: TableRef =>
        reads += t.name.fullName
      case f: FileScan =>
        reads += f.filePath
      case f: FileRef =>
        reads += f.filePath
      case f: TableFunctionCall =>
        reads += s"${f.name.fullName}(...)"
      case _: RawSQL =>
        reads += "a sql\"...\" query"
      case w: WithQuery =>
        ctes ++= w.queryDefs.map(_.alias.fullName)
    }
    val calls = List.newBuilder[String]
    query.traverseExpressions {
      case c if ContextWindow.isContext(c) =>
        calls += "the current time"
      case e =>
        calls ++= IncrementalSources.volatileCall(e)
    }
    (reads.filterNot(ctes.contains).toList, calls.result().headOption)

  /**
    * Compare the rows of `after` with those of `before`, both what a `from` clause reads, by `key`
    * when both have it. `run` returns the rows of an SQL query as text. The rows of `after` are
    * read once, and again for examples when some differ. With `castsToText`, SQL casts the values
    * of the examples to text
    */
  def of(
      before: String,
      after: String,
      beforeColumns: List[NamedType],
      afterColumns: List[NamedType],
      key: List[String],
      castsToText: Boolean = false
  )(run: String => Seq[IndexedSeq[Option[String]]]): Either[String, RowChanges] =
    def nameOf(c: NamedType) = c.name.name
    val shared               = beforeColumns.filter(b =>
      afterColumns.exists(a =>
        nameOf(a).equalsIgnoreCase(nameOf(b)) &&
          a.dataType.typeDescription == b.dataType.typeDescription
      )
    )
    val keys = key.flatMap(k => shared.find(c => nameOf(c).equalsIgnoreCase(k)))
    if shared.isEmpty then
      Left("it shares no column with the built table")
    else if keys.size < key.size then
      Left(
        s"the key ${key.mkString(
            ", "
          )} isn't in both the query and the built table with the same type"
      )
    else
      val sql  = ComparisonSQL(before, after, shared, keys)
      val row  = run(sql.summary).head.map(_.fold(0L)(v => BigDecimal(v).toLong))
      val none = RowChanges(
        row(0),
        row(1),
        row(2),
        row(3),
        row(4),
        keys.map(nameOf),
        skipped = afterColumns
          .map(nameOf)
          .filter(n =>
            beforeColumns.exists(b => nameOf(b).equalsIgnoreCase(n)) &&
              !shared.exists(c => nameOf(c).equalsIgnoreCase(n))
          )
      )
      if none.isEmpty then
        Right(none)
      else
        Right(
          none.copy(examples =
            examplesOf(run(sql.examples(MaxExamples, castsToText)), shared, keys)
          )
        )
    end if

  end of

  // Rows of the shared columns and then `ComparisonSQL`'s change, where the old and the new version
  // of a changed row are next to each other
  private def examplesOf(
      rows: Seq[IndexedSeq[Option[String]]],
      columns: List[NamedType],
      keys: List[NamedType]
  ): List[String] =
    val names                                   = columns.map(_.name.name)
    val isKey                                   = columns.map(keys.contains)
    def text(v: Option[String])                 = v.getOrElse("null")
    def values(row: IndexedSeq[Option[String]]) = names.zip(row).map((n, v) => s"${n} = ${text(v)}")
    def keyOf(row: IndexedSeq[Option[String]])  = isKey
      .zip(row)
      .collect { case (true, v) =>
        v
      }
    def change(row: IndexedSeq[Option[String]]): Long = BigDecimal(row(names.size).get).toLong

    def lines(rest: List[IndexedSeq[Option[String]]]): List[String] =
      rest match
        case was :: now :: tail
            if keys.nonEmpty && change(was) == -1 && change(now) == 1 && keyOf(was) == keyOf(now) =>
          val id = values(was)
            .zip(isKey)
            .collect { case (v, true) =>
              v
            }
          val to = names
            .indices
            .filter(i => was(i) != now(i))
            .map(i => s"${names(i)} ${text(was(i))} -> ${text(now(i))}")
          s"~ ${id.mkString(", ")}: ${to.mkString(", ")}" :: lines(tail)
        case row :: tail =>
          val n    = change(row)
          val sign =
            if n > 0 then
              "+"
            else
              "-"
          val times =
            if n.abs > 1 then
              s" (${n.abs} times)"
            else
              ""
          s"${sign} ${values(row).mkString(", ")}${times}" :: lines(tail)
        case Nil =>
          Nil
    lines(rows.toList)

  end examplesOf

end RowChanges

/**
  * SQL that compares the rows of `before` and `after` in `columns`, for the wvlet engine, DuckDB,
  * and Trino. Both sides are grouped by all columns, which counts repeated rows and matches NULLs
  */
private class ComparisonSQL(
    before: String,
    after: String,
    columns: List[NamedType],
    keys: List[NamedType]
):
  import ComparisonSQL.*

  private def list(cs: List[NamedType]): String = cs.map(c => quoted(c.name.name)).mkString(", ")
  private val cols                              = list(columns)

  // Each distinct row with its number in `after` and in `before`
  private val counted =
    s"""select ${cols}, sum(__wv_in_after) as __wv_after, sum(__wv_in_before) as __wv_before
       |from (
       |select ${cols}, 1 as __wv_in_after, 0 as __wv_in_before from ${after} as __wv_x
       |union all
       |select ${cols}, 0 as __wv_in_after, 1 as __wv_in_before from ${before} as __wv_y
       |) as __wv_both
       |group by ${cols}""".stripMargin

  private val more = "case when __wv_after > __wv_before then __wv_after - __wv_before else 0 end"
  private val less = "case when __wv_before > __wv_after then __wv_before - __wv_after else 0 end"

  /** The rows before and after, and the added, removed, and changed ones */
  def summary: String =
    def total(e: String) = s"cast(sum(${e}) as bigint)"
    if keys.isEmpty then
      s"""select ${total("__wv_before")}, ${total("__wv_after")}, ${total(more)}, ${total(less)}, 0
         |from (
         |${counted}
         |) as __wv_rows""".stripMargin
    else
      s"""select ${total("__wv_b")}, ${total("__wv_a")},
         |${total("case when __wv_more > __wv_less then __wv_more - __wv_less else 0 end")},
         |${total("case when __wv_less > __wv_more then __wv_less - __wv_more else 0 end")},
         |${total("case when __wv_more > __wv_less then __wv_less else __wv_more end")}
         |from (
         |select ${list(keys)}, sum(__wv_before) as __wv_b, sum(__wv_after) as __wv_a,
         |sum(${more}) as __wv_more, sum(${less}) as __wv_less
         |from (
         |${counted}
         |) as __wv_rows
         |group by ${list(keys)}
         |) as __wv_keys""".stripMargin

  /**
    * Up to `n` changed, added, and removed rows each: the columns, cast to text with `asText`, and
    * by how many rows each differs
    */
  def examples(n: Int, asText: Boolean): String =
    def kind(over: String) =
      if keys.isEmpty then
        "case when __wv_after > __wv_before then 1 else 2 end"
      else
        s"""case when sum(${more}) ${over} > 0 and sum(${less}) ${over} > 0 then 0
           |when __wv_after > __wv_before then 1 else 2 end""".stripMargin
    val order =
      (
        if keys.isEmpty then
          columns.filter(isOrdered)
        else
          keys
      ).map(c => quoted(c.name.name)) :+ "__wv_change"
    val shown = columns
      .map(c => quoted(c.name.name))
      .map(c =>
        if asText then
          s"cast(${c} as varchar)"
        else
          c
      )
      .mkString(", ")
    s"""select ${shown}, cast(__wv_change as bigint)
       |from (
       |select ${cols}, __wv_change, __wv_kind,
       |row_number() over (partition by __wv_kind order by ${order.mkString(", ")}) as __wv_n
       |from (
       |select ${cols}, __wv_after - __wv_before as __wv_change,
       |${kind(s"over (partition by ${list(keys)})")} as __wv_kind
       |from (
       |${counted}
       |having sum(__wv_in_after) <> sum(__wv_in_before)
       |) as __wv_rows
       |) as __wv_kinds
       |) as __wv_numbered
       |where __wv_n <= case when __wv_kind = 0 then ${2 * n} else ${n} end
       |order by __wv_kind, __wv_n""".stripMargin

  end examples

end ComparisonSQL

private object ComparisonSQL:
  /** The table `name`, whose parts are separated by dots, as SQL names it */
  def tableOf(name: String): String = name.split("\\.").map(quoted).mkString(".")

  // Nested values may have no order
  private def isOrdered(c: NamedType): Boolean =
    val t = c.dataType.typeDescription.toLowerCase
    !Seq("array", "list", "map", "record", "struct", "json", "any", "null", "variant", "[", "{")
      .exists(t.startsWith)
