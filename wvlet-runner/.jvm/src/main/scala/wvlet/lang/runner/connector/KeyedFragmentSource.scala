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
package wvlet.lang.runner.connector

import wvlet.lang.connector.KeyBound
import wvlet.lang.connector.KeyBounds
import wvlet.lang.connector.KeyedTable
import wvlet.lang.connector.KeyedTableStore
import wvlet.lang.connector.KeyedTransaction
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Field
import wvlet.lang.engine.vector.Schema
import wvlet.lang.engine.vector.VecBuilder
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*
import wvlet.uni.cloud.parquet.ParquetFilter

/** How a scan of a keyed table finds its rows: a key range, point gets, or an index lookup */
enum KeyAccess:
  case Range(bounds: KeyBounds)
  // Whole keys, each in key order
  case Keys(keys: Seq[Seq[Any]])
  case Index(column: String, value: Any)

object KeyAccess:
  val all: KeyAccess = Range(KeyBounds.all)

/**
  * The key range a filter over a keyed table implies: equalities on the leading key columns, then a
  * range on the next one. Only literals of the key column's own type narrow the range, so the rows
  * read are always a superset of the filter's; the engine still applies the whole filter
  */
object KeyFilters:
  // Point gets beyond this many keys read a key range or the table instead
  val maxPointKeys = 1000

  /**
    * A conjunct of a filter that fixes one column: a comparison (`=`, `<`, `<=`, `>`, `>=`) with a
    * value, or `in` a list of values, all of the column's own type
    */
  enum Term:
    case Cmp(column: String, op: String, value: Any)
    case In(column: String, values: Seq[Any])

    def column: String

  /**
    * The access a filter implies: point gets when it fixes every key column, some with `in`, else a
    * key range when it fixes a leading key column, else an index lookup when it fixes an indexed
    * column, else the whole table
    */
  def accessOf(cond: Expression, table: KeyedTable): KeyAccess = accessOf(
    termsOf(cond, table),
    table
  )

  /** The access the engine's scan filter over the table's columns implies, as [[accessOf]] */
  def accessOf(filter: ParquetFilter, table: KeyedTable): KeyAccess = accessOf(
    termsOf(filter, table),
    table
  )

  private def accessOf(terms: List[Term], table: KeyedTable): KeyAccess = keysOf(terms, table)
    .map(KeyAccess.Keys(_))
    .getOrElse(rangeOrIndexOf(terms, table))

  /**
    * The whole keys a filter fixes when it has `in` on a key column and an equality or `in` on
    * every other one: the combinations of their values, at most [[maxPointKeys]]
    */
  def keysOf(cond: Expression, table: KeyedTable): Option[Seq[Seq[Any]]] = keysOf(
    termsOf(cond, table),
    table
  )

  private def keysOf(terms: List[Term], table: KeyedTable): Option[Seq[Seq[Any]]] =
    def isKey(column: String): Boolean = table.key.exists(_.equalsIgnoreCase(column))
    // The values a conjunct fixes `column` to
    def valuesOf(column: String): Option[Seq[Any]] = terms.collectFirst {
      case Term.In(c, values) if c.equalsIgnoreCase(column) =>
        // -0.0 and 0.0 are one key to the engine
        values.distinctBy {
          case d: Double =>
            d + 0.0
          case v =>
            v
        }
      case Term.Cmp(c, "=", v) if c.equalsIgnoreCase(column) =>
        Seq(v)
    }
    if !terms.exists {
        case Term.In(c, _) =>
          isKey(c)
        case _ =>
          false
      }
    then
      None
    else
      table
        .key
        .foldLeft(Option(Seq(Seq.empty[Any]))) { (acc, k) =>
          for
            keys   <- acc
            values <- valuesOf(k)
            if keys.size.toLong * values.size <= maxPointKeys
          yield
            for
              key <- keys
              v   <- values
            yield key :+ v
        }

  end keysOf

  private def rangeOrIndexOf(terms: List[Term], table: KeyedTable): KeyAccess =
    val bounds = boundsOf(terms, table)
    if !bounds.isAll then
      KeyAccess.Range(bounds)
    else
      terms
        .collectFirst(
          Function.unlift {
            case Term.Cmp(c, "=", v) =>
              table.indexes.find(_.equalsIgnoreCase(c)).map(KeyAccess.Index(_, v))
            case _ =>
              None
          }
        )
        .getOrElse(KeyAccess.all)

  /**
    * The key bounds of `cond`: equalities on the leading key columns, then a range on the next one
    * unless it is text, whose key order (UTF-8 bytes) differs from the engine's string order
    */
  def boundsOf(cond: Expression, table: KeyedTable): KeyBounds = boundsOf(
    termsOf(cond, table),
    table
  )

  private def boundsOf(terms: List[Term], table: KeyedTable): KeyBounds =
    def find(column: String, ops: Set[String]): Option[(String, Any)] = terms.collectFirst {
      case Term.Cmp(c, op, v) if c.equalsIgnoreCase(column) && ops.contains(op) =>
        op -> v
    }
    val prefix =
      table.key.iterator.map(k => find(k, Set("=")).map(_._2)).takeWhile(_.isDefined).flatten.toSeq
    if prefix.size == table.key.size then
      KeyBounds(prefix = prefix)
    else
      val next = table.key(prefix.size)
      if typeOf(table, next).contains(DataType.StringType) then
        KeyBounds(prefix)
      else
        val lower = find(next, Set(">", ">=")).map((op, v) => KeyBound(v, op == ">="))
        val upper = find(next, Set("<", "<=")).map((op, v) => KeyBound(v, op == "<="))
        KeyBounds(prefix, lower, upper)

  private def typeOf(table: KeyedTable, column: String): Option[DataType] = table
    .columns
    .collectFirst {
      case (n, t) if n.equalsIgnoreCase(column) =>
        t
    }

  /** The terms of the conjuncts of `cond` comparing a column with literals of its type */
  private def termsOf(cond: Expression, table: KeyedTable): List[Term] =
    def valueOf(column: String, e: Expression): Option[Any] = typeOf(table, column).flatMap(
      literalOf(e, _)
    )
    conjuncts(cond).flatMap {
      case In(c, list, _) =>
        columnOf(c)
          .flatMap { column =>
            val values = list.flatMap(valueOf(column, _))
            Option.when(values.size == list.size)(Term.In(column, values))
          }
          .toList
      case other =>
        term(other).flatMap((c, op, e) => valueOf(c, e).map(Term.Cmp(c, op, _)))
    }

  /**
    * The terms of the conjuncts of the engine's scan filter over columns of the table, with values
    * of the column's type; `or` of equalities on one column is `in`. Text compares only by
    * equality, and doubles not at all: their scan filter bounds are only implied
    */
  private def termsOf(filter: ParquetFilter, table: KeyedTable): List[Term] =
    def valueOf(column: String, v: Any): Option[Any] =
      (typeOf(table, column), v) match
        case (Some(DataType.LongType), l: Long) =>
          Some(l)
        case (Some(DataType.IntType), l: Long) if l.isValidInt =>
          Some(l.toInt)
        case (Some(DataType.StringType), s: String) =>
          Some(s)
        case (Some(DataType.BooleanType), b: Boolean) =>
          Some(b)
        case _ =>
          None
    def opOf(op: ParquetFilter.Op): String =
      op match
        case ParquetFilter.Op.Eq =>
          "="
        case ParquetFilter.Op.Lt =>
          "<"
        case ParquetFilter.Op.LtEq =>
          "<="
        case ParquetFilter.Op.Gt =>
          ">"
        case ParquetFilter.Op.GtEq =>
          ">="
    def cmp(f: ParquetFilter): Option[Term.Cmp] =
      f match
        case ParquetFilter.Compare(c, op, v) =>
          val o = opOf(op)
          for
            value <- valueOf(c, v)
            if o == "=" || !typeOf(table, c).contains(DataType.StringType)
          yield Term.Cmp(c, o, value)
        case _ =>
          None
    // The equalities of an `or` of equalities on one column
    def equalities(f: ParquetFilter): Option[List[Term.Cmp]] =
      f match
        case ParquetFilter.Or(a, b) =>
          for
            x <- equalities(a)
            y <- equalities(b)
          yield x ++ y
        case other =>
          cmp(other).filter(_.op == "=").map(List(_))
    filter match
      case ParquetFilter.And(a, b) =>
        termsOf(a, table) ++ termsOf(b, table)
      case or: ParquetFilter.Or =>
        equalities(or)
          .filter(eqs => eqs.map(_.column.toLowerCase).distinct.size == 1)
          .map(eqs => Term.In(eqs.head.column, eqs.map(_.value)))
          .toList
      case other =>
        cmp(other).toList

  end termsOf

  private def conjuncts(e: Expression): List[Expression] =
    e match
      case And(l, r, _) =>
        conjuncts(l) ++ conjuncts(r)
      case ParenthesizedExpression(c, _) =>
        conjuncts(c)
      case other =>
        List(other)

  private def columnOf(e: Expression): Option[String] =
    e match
      case a: ResolvedAttribute =>
        Some(a.name.name)
      case id: Identifier if !id.isInstanceOf[Wildcard] =>
        Some(id.unquotedValue)
      case _ =>
        None

  private val flipped = Map("=" -> "=", "<" -> ">", "<=" -> ">=", ">" -> "<", ">=" -> "<=")

  private def term(e: Expression): List[(String, String, Expression)] =
    def cmp(op: String, l: Expression, r: Expression) =
      columnOf(l).map(c => (c, op, r)).orElse(columnOf(r).map(c => (c, flipped(op), l))).toList
    e match
      case Eq(l, r, _) =>
        cmp("=", l, r)
      case LessThan(l, r, _) =>
        cmp("<", l, r)
      case LessThanOrEq(l, r, _) =>
        cmp("<=", l, r)
      case GreaterThan(l, r, _) =>
        cmp(">", l, r)
      case GreaterThanOrEq(l, r, _) =>
        cmp(">=", l, r)
      case Between(c, a, b, _) =>
        columnOf(c).toList.flatMap(n => List((n, ">=", a), (n, "<=", b)))
      case _ =>
        Nil

  /** The value of literal `e` when it has the column's type exactly */
  private def literalOf(e: Expression, tpe: DataType): Option[Any] =
    (e, tpe) match
      case (l: LongLiteral, DataType.LongType) =>
        Some(l.value)
      case (l: LongLiteral, DataType.IntType) if l.value.isValidInt =>
        Some(l.value.toInt)
      case (d: DoubleLiteral, DataType.DoubleType) =>
        Some(d.value)
      case (s: StringLiteral, DataType.StringType) =>
        Some(s.unquotedValue)
      case (_: TrueLiteral, DataType.BooleanType) =>
        Some(true)
      case (_: FalseLiteral, DataType.BooleanType) =>
        Some(false)
      case _ =>
        None

end KeyFilters

/**
  * One transaction of a keyed-table store shared by the scans of one statement, so that they read
  * the same version. The last scan to close it rolls it back: reads commit nothing. With `outer`,
  * the scans read in that transaction (a write statement's), which its owner commits
  */
class SharedKeyedTransaction(store: KeyedTableStore, outer: Option[KeyedTransaction] = None):
  private var users                         = 0
  private var txn: Option[KeyedTransaction] = outer

  def acquire(): Unit = synchronized(users += 1)

  /** Runs `f` on the transaction, one caller at a time, as engine scans may run in parallel */
  def read[A](f: KeyedTransaction => A): A = synchronized {
    val t = txn.getOrElse {
      val t = store.begin()
      txn = Some(t)
      t
    }
    f(t)
  }

  /** The rows of `table` that `access` selects */
  def rows(table: KeyedTable, access: KeyAccess): IndexedSeq[Array[Any]] =
    access match
      case KeyAccess.Range(b) =>
        read(_.scan(table.name, b).toIndexedSeq)
      case KeyAccess.Keys(keys) =>
        read(t => keys.flatMap(t.get(table.name, _)).toIndexedSeq)
      case KeyAccess.Index(column, value) =>
        read(_.lookup(table.name, column, value).toIndexedSeq)

  def release(): Unit = synchronized {
    users -= 1
    if users <= 0 && outer.isEmpty then
      txn.foreach(_.rollback())
      txn = None
  }

end SharedKeyedTransaction

/**
  * A table of a keyed-table store read by the wvlet engine: the rows within `bounds`, read in the
  * statement's transaction when the engine first scans it
  */
class KeyedFragmentSource(
    val name: String,
    val site: String,
    table: KeyedTable,
    txn: SharedKeyedTransaction,
    access: KeyAccess,
    declared: Option[Schema]
) extends RemoteFragmentSource:
  txn.acquire()

  override def fragment: String =
    access match
      case KeyAccess.Range(b) if b.isAll =>
        table.name
      case other =>
        s"${table.name} ${other}"

  override lazy val schema: Schema = declared.getOrElse(
    Schema(
      table
        .columns
        .map((n, t) => Field(n, wvlet.lang.engine.catalog.StringRows.ptypeOf(t)))
        .toIndexedSeq
    )
  )

  override def uniqueKeys: Seq[Seq[String]] = Seq(table.key)

  override def takesKeyRanges: Boolean = true

  override def canFilterOn(column: String): Boolean = (table.key ++ table.indexes).exists(
    _.equalsIgnoreCase(column)
  )

  // The rows of each access read so far: scans of a table read twice may read different ranges
  private val rowsOf = scala.collection.mutable.Map.empty[KeyAccess, IndexedSeq[Array[Any]]]

  /** The access of a scan: the one staging chose, else the one its filter implies */
  private def accessOf(spec: ScanSpec): KeyAccess =
    access match
      case KeyAccess.Range(b) if b.isAll =>
        spec.filter.map(KeyFilters.accessOf(_, table)).getOrElse(access)
      case other =>
        other

  override def estimatedRows: Option[Long] = None

  override def scan(spec: ScanSpec): Iterator[Batch] = Iterator
    .single(())
    .flatMap { _ =>
      val a     = accessOf(spec)
      val rows  = synchronized(rowsOf.getOrElseUpdate(a, txn.rows(table, a)))
      val names = schema.names
      val cols  = spec.columns.getOrElse(names)
      val idx   = cols.map(c => table.columns.indexWhere(_._1.equalsIgnoreCase(c))).toIndexedSeq
      val vecs  = idx
        .zip(cols)
        .map { (i, c) =>
          val b = VecBuilder(schema(names.indexOf(c)).ptype, rows.size)
          rows.foreach { r =>
            val v = r(i)
            if v == null then
              b.addNull()
            else
              b.add(v)
          }
          b.result()
        }
      Iterator.single(Batch(vecs.toArray, rows.size))
    }

  private var closed = false

  override def close(): Unit = synchronized {
    if !closed then
      closed = true
      txn.release()
  }

end KeyedFragmentSource
