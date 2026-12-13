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
package wvlet.lang.oltp.pg

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.parser.SqlParser
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

/** An expression of the supported subset, evaluated against one row and the parameters */
private[pg] enum PgExpr:
  /** A literal; a quoted string is untyped until a column or an operator gives it a type */
  case Lit(value: Any)

  /** Parameter `$n`, 0-based */
  case Param(index: Int)
  case Col(index: Int)
  case Arith(op: Char, left: PgExpr, right: PgExpr)
  case Neg(child: PgExpr)
  case CastTo(child: PgExpr, tpe: PgType)

  def eval(row: Array[Any], params: IndexedSeq[Any]): Any =
    this match
      case Lit(v) =>
        v
      case Param(i) =>
        params(i)
      case Col(i) =>
        row(i)
      case CastTo(c, t) =>
        t.coerce(c.eval(row, params))
      case Neg(c) =>
        Arith('-', Lit(0L), c).eval(row, params)
      case Arith(op, l, r) =>
        PgExpr.arith(op, l.eval(row, params), r.eval(row, params))

  /** The largest parameter number used, or 0 */
  def maxParam: Int =
    this match
      case Param(i) =>
        i + 1
      case Arith(_, l, r) =>
        l.maxParam.max(r.maxParam)
      case Neg(c) =>
        c.maxParam
      case CastTo(c, _) =>
        c.maxParam
      case _ =>
        0

end PgExpr

private[pg] object PgExpr:
  private def number(v: Any): Any =
    v match
      case s: String =>
        s.trim.toLongOption.orElse(s.trim.toDoubleOption).getOrElse(PgType.Float8.parseText(s))
      case i: Int =>
        i.toLong
      case b: Boolean =>
        throw PgError(SqlState.DatatypeMismatch, "operator does not exist for type boolean")
      case other =>
        other

  def arith(op: Char, a: Any, b: Any): Any =
    if a == null || b == null then
      null
    else
      val divisor = number(b)
      if (op == '/' || op == '%') && (divisor == 0L || divisor == 0.0) then
        throw PgError(SqlState.DivisionByZero, "division by zero")
      (number(a), divisor) match
        case (x: Long, y: Long) =>
          try
            op match
              case '+' =>
                Math.addExact(x, y)
              case '-' =>
                Math.subtractExact(x, y)
              case '*' =>
                Math.multiplyExact(x, y)
              case '/' =>
                if x == Long.MinValue && y == -1 then
                  throw ArithmeticException()
                x / y
              case _ =>
                x % y
          catch
            case _: ArithmeticException =>
              throw PgError(SqlState.NumericValueOutOfRange, "bigint out of range")
        case (x, y) =>
          val (p, q) = (x.asInstanceOf[Number].doubleValue, y.asInstanceOf[Number].doubleValue)
          op match
            case '+' =>
              p + q
            case '-' =>
              p - q
            case '*' =>
              p * q
            case '/' =>
              p / q
            case _ =>
              p % q
      end match

end PgExpr

/** How a SELECT finds its rows */
private[pg] enum PgWhere:
  case All

  /** Equalities on every primary key column, in key order */
  case Key(values: Seq[PgExpr])
  case Index(column: Int, value: PgExpr)

/** A statement of the supported subset */
private[pg] enum PgStatement:
  case Empty
  case Begin
  case Commit
  case Rollback

  /** SET and RESET, accepted and ignored */
  case SetParam(tag: String)

  /** SHOW of a server parameter */
  case Show(name: String)

  /** SELECT over a table, or of expressions without FROM when `table` is None */
  case Select(
      table: Option[PgTable],
      items: Seq[(String, PgType, PgExpr)],
      where: PgWhere,
      limit: Option[Long]
  )

  case Insert(table: PgTable, rows: Seq[Array[PgExpr]])
  case Update(table: PgTable, sets: Seq[(Int, PgExpr)], key: Seq[PgExpr])
  case Delete(table: PgTable, key: Seq[PgExpr])

  /**
    * The type each of the first `n` parameters takes from where it is used: the column it is
    * compared with or assigned to, or the column on the other side of an arithmetic operator
    */
  def paramTypes(n: Int): IndexedSeq[Option[PgType]] =
    val out = Array.fill[Option[PgType]](n)(None)
    def visit(e: PgExpr, target: Option[PgType], cols: Seq[PgColumn]): Unit =
      e match
        case PgExpr.Param(i) =>
          if i < n && out(i).isEmpty then
            out(i) = target
        case PgExpr.Arith(_, l, r) =>
          def colType(x: PgExpr) =
            x match
              case PgExpr.Col(c) =>
                Some(cols(c).tpe)
              case _ =>
                None
          val t = colType(l).orElse(colType(r)).orElse(target)
          visit(l, t, cols)
          visit(r, t, cols)
        case PgExpr.Neg(c) =>
          visit(c, target, cols)
        case PgExpr.CastTo(c, t) =>
          visit(c, Some(t), cols)
        case _ =>
          ()
    def visitKey(t: PgTable, es: Seq[PgExpr]): Unit = es
      .zip(t.keyIndexes)
      .foreach((e, i) => visit(e, Some(t.columns(i).tpe), t.columns))
    this match
      case Select(table, items, where, _) =>
        val cols = table.fold(Seq.empty[PgColumn])(_.columns)
        items.foreach(i => visit(i._3, None, cols))
        (table, where) match
          case (Some(t), PgWhere.Key(es)) =>
            visitKey(t, es)
          case (Some(t), PgWhere.Index(c, e)) =>
            visit(e, Some(t.columns(c).tpe), cols)
          case _ =>
            ()
      case Insert(t, rows) =>
        rows.foreach(_.zipWithIndex.foreach((e, i) => visit(e, Some(t.columns(i).tpe), t.columns)))
      case Update(t, sets, k) =>
        sets.foreach((i, e) => visit(e, Some(t.columns(i).tpe), t.columns))
        visitKey(t, k)
      case Delete(t, k) =>
        visitKey(t, k)
      case _ =>
        ()
    out.toIndexedSeq

  end paramTypes

  /** The number of parameters the statement takes */
  def paramCount: Int =
    def max(es: Iterable[PgExpr]): Int = es.foldLeft(0)((m, e) => m.max(e.maxParam))
    this match
      case Select(_, items, where, _) =>
        val w =
          where match
            case PgWhere.Key(es) =>
              max(es)
            case PgWhere.Index(_, e) =>
              e.maxParam
            case PgWhere.All =>
              0
        max(items.map(_._3)).max(w)
      case Insert(_, rows) =>
        max(rows.flatten)
      case Update(_, sets, key) =>
        max(sets.map(_._2)).max(max(key))
      case Delete(_, key) =>
        max(key)
      case _ =>
        0

end PgStatement

/** The tables served over the wire, by lower-case name */
case class PgCatalog(tables: Seq[PgTable]):
  private val byName = tables.map(t => t.name.toLowerCase -> t).toMap
  require(byName.size == tables.size, "Table names must be unique, ignoring case")

  def find(name: String): Option[PgTable] = byName.get(name.toLowerCase)

  def table(name: String): PgTable = find(name).getOrElse {
    throw PgError(SqlState.UndefinedTable, s"relation \"${name}\" does not exist")
  }

/** Turns SQL text into [[PgStatement]]s */
private[pg] object PgSql:
  private val supported =
    "Supported statements: SELECT ... FROM t [WHERE <primary key> | <indexed column> = value] " +
      "[LIMIT n]; INSERT INTO t [(columns)] VALUES ...; UPDATE t SET ... WHERE <primary key>; " +
      "DELETE FROM t WHERE <primary key>; BEGIN, COMMIT, ROLLBACK, SET, SHOW, where " +
      "<primary key> is key_column = value for each primary key column, joined by AND"

  private def unsupported(what: String): PgError = PgError(
    SqlState.FeatureNotSupported,
    s"${what} is not supported. ${supported}"
  )

  /**
    * Splits a query string into statements at semicolons outside quotes and comments. Blank
    * statements are dropped.
    */
  def split(sql: String): Seq[String] =
    val out                       = Seq.newBuilder[String]
    var start                     = 0
    var i                         = 0
    val n                         = sql.length
    def skipQuoted(q: Char): Unit =
      i += 1
      var done = false
      while !done && i < n do
        if sql(i) == q then
          if i + 1 < n && sql(i + 1) == q then
            i += 2
          else
            i += 1
            done = true
        else
          i += 1
    while i < n do
      sql(i) match
        case 'e' | 'E'
            if i + 1 < n && sql(i + 1) == '\'' &&
              (i == 0 || !(sql(i - 1).isLetterOrDigit || sql(i - 1) == '_')) =>
          // E'...' strings escape quotes with a backslash too
          i += 2
          var done = false
          while !done && i < n do
            sql(i) match
              case '\\' =>
                i += 2
              case '\'' if i + 1 < n && sql(i + 1) == '\'' =>
                i += 2
              case '\'' =>
                i += 1
                done = true
              case _ =>
                i += 1
        case '\'' | '"' =>
          skipQuoted(sql(i))
        case '-' if i + 1 < n && sql(i + 1) == '-' =>
          while i < n && sql(i) != '\n' do
            i += 1
        case '/' if i + 1 < n && sql(i + 1) == '*' =>
          val end = sql.indexOf("*/", i + 2)
          i =
            if end < 0 then
              n
            else
              end + 2
        case ';' =>
          out += sql.substring(start, i)
          i += 1
          start = i
        case _ =>
          i += 1
    end while
    out += sql.substring(start)
    out.result().filter(s => stripComments(s).nonEmpty)

  end split

  /** `s` without leading whitespace and comments */
  private def stripComments(s: String): String =
    var t       = s.trim
    var changed = true
    while changed do
      changed = false
      if t.startsWith("--") then
        val nl = t.indexOf('\n')
        t =
          if nl < 0 then
            ""
          else
            t.substring(nl + 1).trim
        changed = true
      else if t.startsWith("/*") then
        val end = t.indexOf("*/")
        t =
          if end < 0 then
            ""
          else
            t.substring(end + 2).trim
        changed = true
    t

  /** Parses one statement */
  def parse(sql: String, catalog: PgCatalog): PgStatement =
    val text  = stripComments(sql)
    val words = text.toLowerCase.split("[\\s;]+").filter(_.nonEmpty).toList
    words match
      case Nil =>
        PgStatement.Empty
      case ("begin" | "start") :: _ =>
        if words.head == "start" && words.lift(1) != Some("transaction") then
          throw unsupported("START")
        PgStatement.Begin
      case ("commit" | "end") :: rest if rest.forall(Set("transaction", "work")) =>
        PgStatement.Commit
      case ("rollback" | "abort") :: rest if rest.forall(Set("transaction", "work")) =>
        PgStatement.Rollback
      case ("savepoint" | "release") :: _ | ("rollback" | "abort") :: "to" :: _ =>
        throw unsupported("Savepoints")
      case ("commit" | "end" | "rollback" | "abort") :: _ | "prepare" :: "transaction" :: _ =>
        throw unsupported(s"${text}")
      case "set" :: _ =>
        PgStatement.SetParam("SET")
      case "reset" :: _ =>
        PgStatement.SetParam("RESET")
      case "show" :: rest =>
        PgStatement.Show(rest.mkString(" "))
      case _ =>
        val plan =
          try
            SqlParser(CompilationUnit.fromSqlString(text)).parse()
          catch
            case e: WvletLangException =>
              throw PgError(SqlState.SyntaxError, e.getMessage)
        plan match
          case PackageDef(_, List(stmt), _, _) =>
            Converter(catalog).statement(stmt)
          case _ =>
            throw unsupported("This statement")
    end match

  end parse

  private class Converter(catalog: PgCatalog):
    private var nextAnonymous = 0

    def statement(p: LogicalPlan): PgStatement =
      p match
        case Query(body, _) =>
          select(body)
        case InsertInto(target, columns, Values(rows, _, _), _, _) =>
          insert(tableOf(target), columns.map(_.leafName), rows)
        case u: UpdateRows =>
          val t    = tableOf(u.target)
          val sets = u
            .assignments
            .map { a =>
              val i = column(t, a.target.leafName)
              if t.isKeyColumn(i) then
                throw unsupported("Updating the primary key")
              i -> expr(a.expr, Some(t))
            }
          PgStatement.Update(t, sets, keyOf(t, u.cond, "UPDATE"))
        case d: Delete =>
          val t    = tableOf(d.target)
          val cond =
            d.child match
              case Filter(_: TableRef, c, _) =>
                Some(c)
              case _: TableRef =>
                None
              case _ =>
                throw unsupported("This DELETE")
          PgStatement.Delete(t, keyOf(t, cond, "DELETE"))
        case other =>
          throw unsupported(other.nodeName)

    private def tableOf(target: TableOrFileName): PgTable =
      target match
        case q: QualifiedName =>
          catalog.table(q.leafName)
        case _ =>
          throw unsupported("A file target")

    private def column(t: PgTable, name: String): Int = t
      .columnIndex(name)
      .getOrElse {
        throw PgError(
          SqlState.UndefinedColumn,
          s"column \"${name}\" of relation \"${t.name}\" does not exist"
        )
      }

    private def keyOf(t: PgTable, cond: Option[Expression], stmt: String): Seq[PgExpr] =
      where(t, cond) match
        case PgWhere.Key(es) =>
          es
        case _ =>
          throw unsupported(s"${stmt} without WHERE ${keyCondition(t)}")

    private def keyCondition(t: PgTable): String = t
      .primaryKey
      .map(c => s"${c} = value")
      .mkString(" AND ")

    private def unwrap(e: Expression): Expression =
      e match
        case ParenthesizedExpression(c, _) =>
          unwrap(c)
        case other =>
          other

    private def where(t: PgTable, cond: Option[Expression]): PgWhere =
      def conjuncts(e: Expression): List[Expression] =
        unwrap(e) match
          case And(l, r, _) =>
            conjuncts(l) ++ conjuncts(r)
          case other =>
            List(other)
      // (column, value) of `column = value` or `value = column`
      def equality(e: Expression): Option[(Int, PgExpr)] =
        def side(c: Expression, v: Expression): Option[(Int, PgExpr)] =
          unwrap(c) match
            case id: Identifier if !id.isInstanceOf[Wildcard] =>
              Some(column(t, id.unquotedValue) -> expr(v, None))
            case _ =>
              None
        e match
          case Eq(l, r, _) =>
            side(l, r).orElse(side(r, l))
          case _ =>
            None
      def notServed = unsupported(
        s"WHERE other than equalities on the primary key (${t.primaryKey.mkString(", ")}) " +
          "or on one indexed column"
      )
      cond match
        case None =>
          PgWhere.All
        case Some(c) =>
          val eqs = conjuncts(c).map(e => equality(e).getOrElse(throw notServed))
          eqs match
            case List((i, e)) if !t.isKeyColumn(i) && t.indexOf.contains(i) =>
              PgWhere.Index(i, e)
            case _ =>
              val byColumn = eqs.toMap
              if byColumn.size == eqs.size && byColumn.keySet == t.keyIndexes.toSet then
                PgWhere.Key(t.keyIndexes.map(byColumn))
              else
                throw notServed

    end where

    private def select(body: Relation): PgStatement =
      val (rel, limit) =
        body match
          case Limit(c, n, _) =>
            (c, Some(n.value))
          case other =>
            (other, None)
      rel match
        case Project(child, items, _) =>
          val (table, cond) =
            child match
              case _: EmptyRelation =>
                (None, None)
              case r: TableRef =>
                (Some(catalog.table(r.name.leafName)), None)
              case Filter(r: TableRef, c, _) =>
                (Some(catalog.table(r.name.leafName)), Some(c))
              case other =>
                throw unsupported(s"SELECT over ${other.nodeName}")
          val outputs = items.flatMap {
            case SingleColumn(_, _: Wildcard, _) =>
              val t = table.getOrElse(throw unsupported("SELECT * without FROM"))
              t.columns.zipWithIndex.map((c, i) => (c.name, c.tpe, PgExpr.Col(i)))
            case SingleColumn(name, e, _) =>
              val pe    = expr(e, table)
              val label =
                if name.isEmpty then
                  e match
                    case id: Identifier =>
                      id.unquotedValue
                    case _ =>
                      "?column?"
                else
                  name.leafName
              Seq((label, typeOf(pe, table), pe))
            case other =>
              throw unsupported(s"Select item ${other}")
          }
          val w = table.fold(PgWhere.All)(t => where(t, cond))
          PgStatement.Select(table, outputs, w, limit)
        case other =>
          throw unsupported(s"SELECT with ${other.nodeName}")
      end match

    end select

    private def insert(t: PgTable, names: List[String], rows: List[Expression]): PgStatement =
      val targets =
        if names.isEmpty then
          t.columns.indices
        else
          val cols = names.map(column(t, _))
          if cols.distinct.size != cols.size then
            throw PgError(SqlState.DuplicateColumn, "column specified more than once")
          cols
      val converted = rows.map { r =>
        val values =
          r match
            case ArrayConstructor(vs, _) =>
              vs
            case v =>
              List(v)
        if values.size != targets.size then
          throw PgError(
            SqlState.SyntaxError,
            s"INSERT has ${values.size} expressions for ${targets.size} target columns"
          )
        val out = Array.fill[PgExpr](t.columns.size)(PgExpr.Lit(null))
        targets.zip(values).foreach((i, v) => out(i) = expr(v, None))
        out
      }
      PgStatement.Insert(t, converted)

    private def expr(e: Expression, table: Option[PgTable]): PgExpr =
      e match
        case ParenthesizedExpression(c, _) =>
          expr(c, table)
        case l: LongLiteral =>
          PgExpr.Lit(l.value)
        case d: DoubleLiteral =>
          PgExpr.Lit(d.value)
        case d: DecimalLiteral =>
          PgExpr.Lit(d.value.toDouble)
        case s: StringLiteral =>
          PgExpr.Lit(s.unquotedValue)
        case _: TrueLiteral =>
          PgExpr.Lit(true)
        case _: FalseLiteral =>
          PgExpr.Lit(false)
        case _: NullLiteral =>
          PgExpr.Lit(null)
        case p: IndexedParameter =>
          if p.index < 1 then
            throw PgError(SqlState.UndefinedParameter, s"there is no parameter $$${p.index}")
          PgExpr.Param(p.index - 1)
        case _: NoNameParameter =>
          nextAnonymous += 1
          PgExpr.Param(nextAnonymous - 1)
        case ArithmeticUnaryExpr(Sign.Negative, c, _) =>
          expr(c, table) match
            case PgExpr.Lit(v: Long) =>
              PgExpr.Lit(-v)
            case PgExpr.Lit(v: Double) =>
              PgExpr.Lit(-v)
            case other =>
              PgExpr.Neg(other)
        case ArithmeticUnaryExpr(_, c, _) =>
          expr(c, table)
        case ArithmeticBinaryExpr(op, l, r, _) =>
          val c =
            op match
              case BinaryExprType.Add =>
                '+'
              case BinaryExprType.Subtract =>
                '-'
              case BinaryExprType.Multiply =>
                '*'
              case BinaryExprType.Divide =>
                '/'
              case BinaryExprType.Modulus =>
                '%'
              case other =>
                throw unsupported(s"Operator ${other.expr}")
          PgExpr.Arith(c, expr(l, table), expr(r, table))
        case Cast(c, tpe, false, _) =>
          val t = PgType
            .of(tpe.typeName.name)
            .getOrElse(throw unsupported(s"Type ${tpe.typeName.name}"))
          PgExpr.CastTo(expr(c, table), t)
        case id: Identifier if !id.isInstanceOf[Wildcard] =>
          table match
            case Some(t) =>
              PgExpr.Col(column(t, id.unquotedValue))
            case None =>
              throw PgError(
                SqlState.UndefinedColumn,
                s"column \"${id.unquotedValue}\" does not exist"
              )
        case other =>
          throw unsupported(s"Expression ${other.nodeName}")

    /** The output type of a select item */
    private def typeOf(e: PgExpr, table: Option[PgTable]): PgType =
      e match
        case PgExpr.Col(i) =>
          table.get.columns(i).tpe
        case PgExpr.CastTo(_, t) =>
          t
        case PgExpr.Lit(v: Long) =>
          if v.isValidInt then
            PgType.Int4
          else
            PgType.Int8
        case PgExpr.Lit(null) | PgExpr.Param(_) =>
          PgType.Text
        case PgExpr.Lit(v) =>
          PgType.ofValue(v)
        case PgExpr.Neg(c) =>
          typeOf(c, table)
        case PgExpr.Arith(_, l, r) =>
          (typeOf(l, table), typeOf(r, table)) match
            case (PgType.Float8, _) | (_, PgType.Float8) =>
              PgType.Float8
            case (PgType.Int4, PgType.Int4) =>
              PgType.Int4
            case _ =>
              PgType.Int8

  end Converter

end PgSql
