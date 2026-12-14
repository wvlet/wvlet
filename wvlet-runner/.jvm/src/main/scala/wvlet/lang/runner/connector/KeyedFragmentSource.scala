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
    * The access a filter implies: point gets when it fixes every key column, some with `in`, else a
    * key range when it fixes a leading key column, else an index lookup when it fixes an indexed
    * column, else the whole table
    */
  def accessOf(cond: Expression, table: KeyedTable): KeyAccess = keysOf(cond, table)
    .map(KeyAccess.Keys(_))
    .getOrElse(rangeOrIndexOf(cond, table))

  /**
    * The whole keys a filter fixes when it has `in` on a key column and an equality or `in` on
    * every other one: the combinations of their values, at most [[maxPointKeys]]
    */
  def keysOf(cond: Expression, table: KeyedTable): Option[Seq[Seq[Any]]] =
    val types                         = table.columns.map((n, t) => n.toLowerCase -> t).toMap
    val terms                         = conjuncts(cond)
    def isKey(e: Expression): Boolean = columnOf(e).exists(c =>
      table.key.exists(_.equalsIgnoreCase(c))
    )
    // The values a conjunct fixes `column` to, when every one is a literal of its type
    def valuesOf(column: String): Option[Seq[Any]] =
      val tpe = types.get(column.toLowerCase)
      terms
        .iterator
        .flatMap {
          case In(c, list, _) if columnOf(c).exists(_.equalsIgnoreCase(column)) =>
            val values = list.flatMap(e => tpe.flatMap(literalOf(e, _)))
            // -0.0 and 0.0 are one key to the engine
            Option.when(values.size == list.size)(
              values.distinctBy {
                case d: Double =>
                  d + 0.0
                case v =>
                  v
              }
            )
          case other =>
            term(other).collectFirst {
              case (c, "=", e)
                  if c.equalsIgnoreCase(column) && tpe.exists(literalOf(e, _).isDefined) =>
                Seq(literalOf(e, tpe.get).get)
            }
        }
        .nextOption()
    if !terms.exists {
        case In(c, _, _) =>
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

  private def rangeOrIndexOf(cond: Expression, table: KeyedTable): KeyAccess =
    val bounds = boundsOf(cond, table)
    if !bounds.isAll then
      KeyAccess.Range(bounds)
    else
      val types = table.columns.map((n, t) => n.toLowerCase -> t).toMap
      conjuncts(cond)
        .flatMap(term)
        .collectFirst(
          Function.unlift { (c, op, e) =>
            table
              .indexes
              .find(_.equalsIgnoreCase(c))
              .filter(_ => op == "=")
              .flatMap(ix =>
                types.get(ix.toLowerCase).flatMap(literalOf(e, _)).map(KeyAccess.Index(ix, _))
              )
          }
        )
        .getOrElse(KeyAccess.all)

  /**
    * The key bounds of `cond`: equalities on the leading key columns, then a range on the next one
    * unless it is text, whose key order (UTF-8 bytes) differs from the engine's string order
    */
  def boundsOf(cond: Expression, table: KeyedTable): KeyBounds =
    val types = table.columns.map((n, t) => n.toLowerCase -> t).toMap
    // (column, comparison, value) of each conjunct comparing a column with a literal
    val terms                                               = conjuncts(cond).flatMap(term)
    def valueOf(column: String, e: Expression): Option[Any] = types
      .get(column.toLowerCase)
      .flatMap(literalOf(e, _))
    def find(column: String, ops: Set[String]): Option[(String, Any)] = terms.collectFirst {
      case (c, op, e)
          if c.equalsIgnoreCase(column) && ops.contains(op) && valueOf(c, e).isDefined =>
        op -> valueOf(c, e).get
    }
    val prefix =
      table.key.iterator.map(k => find(k, Set("=")).map(_._2)).takeWhile(_.isDefined).flatten.toSeq
    if prefix.size == table.key.size then
      KeyBounds(prefix = prefix)
    else
      val next = table.key(prefix.size)
      if types.get(next.toLowerCase).contains(DataType.StringType) then
        KeyBounds(prefix)
      else
        val lower = find(next, Set(">", ">=")).map((op, v) => KeyBound(v, op == ">="))
        val upper = find(next, Set("<", "<=")).map((op, v) => KeyBound(v, op == "<="))
        KeyBounds(prefix, lower, upper)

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

  private lazy val rows: IndexedSeq[Array[Any]] = txn.rows(table, access)

  override def estimatedRows: Option[Long] = None

  override def scan(spec: ScanSpec): Iterator[Batch] = Iterator
    .single(())
    .flatMap { _ =>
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
