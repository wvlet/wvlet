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
package wvlet.lang.engine
package bench

import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Schema
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

import java.io.File
import java.io.PrintWriter
import java.math.BigDecimal as JBigDecimal
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.sql.Connection
import scala.collection.mutable

/** How a benchmark query's rows compare with DuckDB's, from best to worst */
enum ContentsStatus(val label: String, val failed: Boolean = false):
  /** Not asked for, or the query did not run */
  case NotCompared extends ContentsStatus("not_compared")

  /** Same rows, in the same order if the query orders them */
  case Match extends ContentsStatus("match")

  /** Same rows in another order, with the same sort keys at every position */
  case MatchTies extends ContentsStatus("match_ties")

  /** Same rows in another order, with sort keys that can't be read from the result */
  case OrderUnverified extends ContentsStatus("order_unverified")

  /** Both results are empty, which says nothing about the query */
  case Empty extends ContentsStatus("empty")

  /** The comparison itself failed */
  case Error extends ContentsStatus("error", failed = true)

  /** Different rows, or a different order of the sort keys */
  case Mismatch extends ContentsStatus("MISMATCH", failed = true)

end ContentsStatus

/** The outcome of comparing contents, with the largest relative float difference it accepted */
case class ContentsCheck(status: ContentsStatus, detail: String = "", maxRelDiff: Double = 0.0):
  def worst(that: ContentsCheck): ContentsCheck =
    val w =
      if that.status.ordinal > status.ordinal then
        that
      else
        this
    w.copy(maxRelDiff = math.max(maxRelDiff, that.maxRelDiff))

/**
  * The row order a query asks for: `keys` are the output columns of the sort keys, or None when a
  * sort key is neither an output column nor the source of one
  */
case class ResultOrder(ordered: Boolean, keys: Option[Seq[Int]] = None)

/**
  * Writes the rows of benchmark runs to files in `dir`, and compares them once every query's timed
  * runs are done. Keeping the rows in files keeps them off the heap that the runs are measured on
  */
class BenchContents(dir: File):
  import BenchContents.*

  private val files = mutable.Map.empty[String, Seq[File]]

  /** Forget the files an earlier benchmark left for this query */
  def start(query: String): Unit =
    dir.mkdirs()
    Option(dir.listFiles())
      .toSeq
      .flatten
      .filter(_.getName.startsWith(s"${query}."))
      .foreach(_.delete())
    files.remove(query)

  /** Write the rows of one engine run. `tag` names the engine, e.g. on or off in an A/B run */
  def record(query: String, tag: String, schema: Schema, batches: Seq[Batch]): Unit =
    val done = files.getOrElse(query, Nil)
    val out  = File(dir, s"${query}.${tag}.${done.size}.rows")
    writeEngine(out, schema, batches)
    files(query) = done :+ out

  /** Run `sql` on DuckDB and compare every recorded run of the query with its rows */
  def check(query: String, q: Relation, conn: Connection, sql: String): ContentsCheck =
    try
      val ref = File(dir, s"${query}.duckdb.rows")
      writeDuckDB(ref, conn, sql)
      val expected = read(ref)
      val order    = orderOf(q, sql, expected.columns)
      val runs     = files.getOrElse(query, Nil)
      if runs.isEmpty then
        ContentsCheck(ContentsStatus.Error, "no engine rows were recorded")
      else
        runs
          .map { f =>
            val c = compare(expected, read(f), order)
            if c.detail.isEmpty then
              c
            else
              c.copy(detail = s"${f.getName}: ${c.detail}")
          }
          .reduce(_.worst(_))
    catch
      // An OutOfMemoryError too: a comparison that didn't finish must not lose the timings
      case e: Throwable =>
        ContentsCheck(ContentsStatus.Error, e.toString)

end BenchContents

object BenchContents:
  /**
    * Values of a column that is DOUBLE or FLOAT on either side are equal within this relative
    * difference. All other values must be equal
    */
  val Tolerance: Double = 1e-9

  /** The absolute difference float values near zero may have */
  val ZeroTolerance: Double = 1e-12

  /** A result as encoded cells (see [[encode]]) */
  case class Rows(columns: IndexedSeq[String], rows: IndexedSeq[IndexedSeq[String]])

  private val Null = "\\N"

  private def escape(s: String): String = s
    .replace("\\", "\\\\")
    .replace("\t", "\\t")
    .replace("\n", "\\n")
    .replace("\r", "\\r")

  /**
    * A normalized value as text that starts with its kind: n for integers and decimals, f for
    * floats, b for booleans, s for any other (strings, dates, lists). Only n and f compare as
    * numbers, so the strings '01' and '1' differ
    */
  def encode(v: Any): String =
    v match
      case null =>
        Null
      case i: Int =>
        s"n${i}"
      case l: Long =>
        s"n${l}"
      case d: JBigDecimal =>
        s"n${d.toPlainString}"
      case i: java.math.BigInteger =>
        s"n${i}"
      case d: Double =>
        s"f${d}"
      case f: Float =>
        s"f${f.toDouble}"
      case b: Boolean =>
        s"b${b}"
      case other =>
        s"s${escape(other.toString)}"

  private def write(out: File, columns: Seq[String])(body: (Seq[Any] => Unit) => Unit): Unit =
    val w = PrintWriter(out, UTF_8)
    try
      w.print(columns.map(escape).mkString("", "\t", "\n"))
      body(row => w.print(row.map(encode).mkString("", "\t", "\n")))
      // PrintWriter swallows I/O errors; a cut file must not be compared
      if w.checkError() then
        throw java.io.IOException(s"Failed to write ${out}")
    finally
      w.close()

  def writeEngine(out: File, schema: Schema, batches: Seq[Batch]): Unit =
    val types = schema.types
    write(out, schema.names) { row =>
      batches.foreach { b =>
        (0 until b.size).foreach { i =>
          row(types.indices.map(c => ResultValues.normalizeEngine(b.column(c).get(i), types(c))))
        }
      }
    }

  /** Write DuckDB's rows; a query that runs longer than `timeoutSeconds` fails (0: no limit) */
  def writeDuckDB(out: File, conn: Connection, sql: String, timeoutSeconds: Int = 0): Unit =
    val st = conn.createStatement()
    try
      st.setQueryTimeout(timeoutSeconds)
      val rs = st.executeQuery(sql)
      val md = rs.getMetaData
      val n  = md.getColumnCount
      write(out, (1 to n).map(md.getColumnLabel)) { row =>
        while rs.next() do
          row((1 to n).map(i => ResultValues.readJdbc(rs, i)))
      }
    finally
      st.close()

  def read(f: File): Rows =
    val in = Files.newBufferedReader(f.toPath, UTF_8)
    try
      val columns = in.readLine().split("\t", -1).toIndexedSeq
      val rows    = IndexedSeq.newBuilder[IndexedSeq[String]]
      var line    = in.readLine()
      while line != null do
        rows += line.split("\t", -1).toIndexedSeq
        line = in.readLine()
      Rows(columns, rows.result())
    finally
      in.close()

  /**
    * Compare the rows as multisets, and their order if the query has one. A different order is
    * accepted only as ties: the sort keys must be the same at every position
    */
  def compare(expected: Rows, actual: Rows, order: ResultOrder): ContentsCheck =
    val n                                              = expected.columns.size
    def result(s: ContentsStatus, detail: String = "") = ContentsCheck(s, detail)
    def badRow(r: Rows): Option[IndexedSeq[String]]    = r.rows.find(_.size != n)
    if actual.columns.size != n then
      result(ContentsStatus.Mismatch, s"${actual.columns.size} columns, DuckDB has ${n}")
    else if actual.rows.size != expected.rows.size then
      result(ContentsStatus.Mismatch, s"${actual.rows.size} rows, DuckDB has ${expected.rows.size}")
    else if expected.rows.isEmpty then
      result(ContentsStatus.Empty, "both results are empty")
    else
      badRow(expected).orElse(badRow(actual)) match
        case Some(r) =>
          result(ContentsStatus.Error, s"unreadable row ${r.take(4)}")
        case None =>
          Comparison(expected, actual, order).run()

  /** Compares two results with the same numbers of rows and columns */
  private class Comparison(expected: Rows, actual: Rows, order: ResultOrder):
    private var maxRelDiff = 0.0

    private val columns = expected.columns.indices
    private val isFloat = columns.map(c =>
      expected.rows.exists(_(c).startsWith("f")) || actual.rows.exists(_(c).startsWith("f"))
    )

    private val (floats, exacts) = columns.partition(isFloat)

    private def isNumber(x: String): Boolean = x.startsWith("n") || x.startsWith("f")

    // Decimals by value: 1.50 and 1.5 are equal
    private def canonical(x: String): String =
      if x.startsWith("n") then
        s"n${JBigDecimal(x.substring(1)).stripTrailingZeros().toPlainString}"
      else
        x

    private def floatEq(x: String, y: String): Boolean =
      if !isNumber(x) || !isNumber(y) then
        x == y
      else
        val a = x.substring(1).toDouble
        val b = y.substring(1).toDouble
        if a == b || (a.isNaN && b.isNaN) then
          true
        else
          val diff = math.abs(a - b)
          val rel  = diff / math.max(math.abs(a), math.abs(b))
          // False for NaN and infinity against anything else
          val ok = rel <= Tolerance || diff <= ZeroTolerance
          if ok then
            maxRelDiff = math.max(maxRelDiff, rel)
          ok

    private def cellEq(c: Int, x: String, y: String): Boolean =
      if isFloat(c) then
        floatEq(x, y)
      else
        x == y || canonical(x) == canonical(y)

    // Differences accepted on the way to a rejection don't count
    private def accepted(body: => Boolean): Boolean =
      val before = maxRelDiff
      val ok     = body
      if !ok then
        maxRelDiff = before
      ok

    private def rowEq(cols: Seq[Int])(x: IndexedSeq[String], y: IndexedSeq[String]): Boolean =
      accepted(cols.forall(c => cellEq(c, x(c), y(c))))

    private def sameSequence(cols: Seq[Int]): Boolean = accepted(
      expected.rows.lazyZip(actual.rows).forall(rowEq(cols))
    )

    // Sorts the rows of one group by their floats; non-numbers come first
    private def sortValue(row: IndexedSeq[String], c: Int): Double =
      val x = row(c)
      if isNumber(x) then
        x.substring(1).toDouble
      else
        Double.NegativeInfinity

    private val byFloats: Ordering[IndexedSeq[String]] =
      (x, y) =>
        floats
          .iterator
          .map(c => java.lang.Double.compare(sortValue(x, c), sortValue(y, c)))
          .find(_ != 0)
          .getOrElse(0)

    /**
      * The rows of two groups (same values in the exact columns) left without a partner. Each row
      * gets its own partner, so a duplicate can't stand in for another row
      */
    private def unmatched(
        es: Seq[IndexedSeq[String]],
        as: Seq[IndexedSeq[String]]
    ): (Seq[IndexedSeq[String]], Seq[IndexedSeq[String]]) =
      if floats.isEmpty then
        (es.drop(as.size), as.drop(es.size))
      else
        val sortedE = es.sorted(using byFloats)
        val sortedA = as.sorted(using byFloats).toArray
        val used    = Array.fill(sortedA.length)(false)
        val first   = floats.head
        val left    = Seq.newBuilder[IndexedSeq[String]]
        var from    = 0
        sortedE.foreach { e =>
          val v    = sortValue(e, first)
          val slop = math.max(ZeroTolerance, math.abs(v) * Tolerance * 2)
          // Rows before `from` are used, or too small in the first float for this row and later
          while from < sortedA.length && (used(from) || sortValue(sortedA(from), first) < v - slop)
          do
            from += 1
          var i     = from
          var found = false
          // NaN sorts last and is never above the bound, so NaN rows are all tried
          while !found && i < sortedA.length && !(sortValue(sortedA(i), first) > v + slop) do
            if !used(i) && rowEq(floats)(e, sortedA(i)) then
              used(i) = true
              found = true
            i += 1
          if !found then
            left += e
        }
        (left.result(), sortedA.indices.filterNot(used(_)).map(sortedA(_)))

    private def multisetDiff(): Option[String] =
      def key(r: IndexedSeq[String]): String = exacts.map(c => canonical(r(c))).mkString("\t")
      val es                                 = expected.rows.groupBy(key)
      val as                                 = actual.rows.groupBy(key)
      val pairs                              = (es.keySet ++ as.keySet)
        .iterator
        .map(k => unmatched(es.getOrElse(k, Nil), as.getOrElse(k, Nil)))
        .filter((e, a) => e.nonEmpty || a.nonEmpty)
        .toSeq
      if pairs.isEmpty then
        None
      else
        def show(r: Option[IndexedSeq[String]]): String = r
          .map(_.mkString("[", ", ", "]").take(200))
          .getOrElse("none")
        val onlyE = pairs.flatMap(_._1)
        val onlyA = pairs.flatMap(_._2)
        Some(
          s"${onlyA.size} of ${actual.rows.size} rows have no equal DuckDB row; engine only: ${show(
              onlyA.headOption
            )}, DuckDB only: ${show(onlyE.headOption)}"
        )

    def run(): ContentsCheck =
      val (status, detail) =
        if sameSequence(columns) then
          (ContentsStatus.Match, "")
        else
          multisetDiff() match
            case Some(diff) =>
              val ties =
                if order.ordered && order.keys.exists(sameSequence) then
                  " (the sort keys are equal: check for ties at a LIMIT)"
                else
                  ""
              (ContentsStatus.Mismatch, diff + ties)
            case None if !order.ordered =>
              (ContentsStatus.Match, "")
            case None =>
              order.keys match
                case None =>
                  (
                    ContentsStatus.OrderUnverified,
                    "same rows in another order; the sort keys are not all output columns"
                  )
                case Some(ks) if sameSequence(ks) =>
                  (ContentsStatus.MatchTies, "same rows; ties on the sort keys in another order")
                case Some(_) =>
                  (ContentsStatus.Mismatch, "same rows, but the sort keys are in another order")
      ContentsCheck(status, detail, maxRelDiff)

  end Comparison

  // String literals, quoted names, and comments, in which parentheses and keywords mean nothing
  private val opaqueSql = "'(?:[^']|'')*'|\"[^\"]*\"|--[^\n]*|(?s:/\\*.*?\\*/)".r
  private val orderSql  = "\\(|\\)|\\border\\s+by\\b".r

  /** Whether the SQL has an ORDER BY outside all parentheses */
  def hasOuterOrderBy(sql: String): Boolean =
    var depth = 0
    orderSql
      .findAllIn(opaqueSql.replaceAllIn(sql.toLowerCase, " "))
      .exists {
        case "(" =>
          depth += 1
          false
        case ")" =>
          depth -= 1
          false
        case _ =>
          depth == 0
      }

  /** The order the query asks for, by its plan or by the SQL generated from it */
  def orderOf(q: Relation, sql: String, columns: Seq[String]): ResultOrder =
    def outerSort(r: Relation): Option[Sort] =
      r match
        case s: Sort =>
          Some(s)
        case l: Limit =>
          outerSort(l.child)
        case x: Query =>
          outerSort(x.body)
        case w: WithQuery =>
          outerSort(w.queryBody)
        case _ =>
          None
    def unique(xs: Seq[String], name: String): Option[Int] =
      xs.indices.filter(i => xs(i).equalsIgnoreCase(name)) match
        case Seq(i) =>
          Some(i)
        case _ =>
          None
    outerSort(q) match
      case Some(s) =>
        // The names that the select items read, when they list the output columns one by one
        val items =
          s.child match
            case a: AggSelect if a.selectItems.size == columns.size =>
              a.selectItems
                .map {
                  case SingleColumn(_, n: QualifiedName, _) =>
                    n.fullName
                  case _ =>
                    ""
                }
            case _ =>
              Nil
        val keys = s
          .orderBy
          .map {
            _.sortKey match
              case l: LongLiteral if l.value >= 1 && l.value <= columns.size =>
                Some(l.value.toInt - 1)
              case i: Identifier =>
                // An output column's name hides an input column's, as in SQL
                if columns.exists(_.equalsIgnoreCase(i.unquotedValue)) then
                  unique(columns, i.unquotedValue)
                else
                  unique(items, i.unquotedValue)
              case n: QualifiedName =>
                unique(items, n.fullName)
              case _ =>
                None
          }
        ResultOrder(
          ordered = true,
          if keys.forall(_.isDefined) then
            Some(keys.flatten)
          else
            None
        )
      case None =>
        ResultOrder(ordered = hasOuterOrderBy(sql))
    end match

  end orderOf

end BenchContents
