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
package wvlet.lang.engine.generated

import wvlet.uni.test.check.Gen

import scala.util.Random

/**
  * Generates queries in which an expression and near misses of it stand where an engine may merge
  * them: aggregates and their filters, group keys, windows, OR branches, readers of one CTE, and
  * subqueries over one table. A near miss differs in one thing, at any depth (see [[Sharing.near]])
  */
object SharingGenerator:
  val query: Gen[Query] = Gen { p =>
    Sharing(p.rng).sharing()
  }

  /** Correlated scalar subqueries: see [[Sharing.correlatedScalars]] */
  val correlated: Gen[Query] = Gen { p =>
    Sharing(p.rng).correlatedScalars()
  }

  /** Subqueries of expressions over aggregates: see [[Sharing.aggregated]] */
  val aggregated: Gen[Query] = Gen { p =>
    Sharing(p.rng).aggregated()
  }

  /** Random values of correlated scalar subqueries: see [[Sharing.volatileScalars]] */
  val volatile: Gen[Query] = Gen { p =>
    Sharing(p.rng).volatileScalars()
  }

  private class Sharing(random: Random) extends QueryGenerator.Builder(random):
    /** Flow has no FILTER, IS DISTINCT FROM, IGNORE NULLS, or try_cast: most queries do without */
    private val sqlOnly = chance(45)

    def sharing(): Query =
      r.nextInt(20) match
        case 0 | 1 | 2 | 3 =>
          ordered(aggregates())
        case 4 | 5 | 6 =>
          ordered(groupKeys())
        case 7 | 8 =>
          ordered(windows())
        case 9 | 10 | 11 | 12 =>
          ordered(branches())
        case 13 | 14 | 15 =>
          ordered(readers())
        case 16 =>
          ordered(scalars())
        case 17 =>
          ordered(sameGroups())
        case 18 if chance(60) =>
          ordered(piped(1 + r.nextInt(3), List.fill(1 + r.nextInt(2))(pick(setTypes))))
        case _ =>
          if chance(75) then
            ordered(selfJoin())
          else
            casts()

    private def table(): Source.Table = new Source.Table(pick(Seq("t1", "t1", "t2")), fresh("r"))

    /** A table, or an inner or outer join of two on a key with few values */
    private def tables(): Source =
      val l = table()
      if chance(65) then
        l
      else
        val rt = table()
        val k  = pick(Seq("k", "f", "p", "s"))
        Source.Join(
          pick(Seq(JoinType.Inner, JoinType.Inner, JoinType.Left, JoinType.Right)),
          l,
          rt,
          Some(E.Cmp("=", column(l, k), column(rt, k)))
        )

    private def column(s: Source, name: String): E.Col = s.columns.find(_.name == name).get

    /** Columns an expression here may read: NaN isn't a value of MIN, MAX, lists, or DISTINCT */
    private def safe(cols: List[E.Col]): List[E.Col] = cols.filter(c =>
      comparable(c) && c.name != "d"
    )

    private def const(v: String, t: T): E = E.Const(Lit(Some(v), t))

    /** Text that reads like another constant, a list, or a pattern */
    private val texts = Seq(
      "null",
      "1",
      "0",
      "true",
      "a,b",
      "a', 'b",
      "a  b",
      "a b",
      "a",
      "",
      " ",
      "  ",
      "A"
    )

    private val numbers = Seq("0", "1", "-1")

    /** A value of the type, from few that other types have too */
    private def related(t: T): Lit =
      val v = pick(numbers)
      val s =
        t match
          case T.Str =>
            pick(texts)
          case T.Bool =>
            pick(Seq("true", "false"))
          case T.Date =>
            pick(Seq("1970-01-01", "1969-12-31", "1970-01-02"))
          case T.Timestamp =>
            pick(
              Seq("1970-01-01 00:00:00", "1970-01-01 00:00:00.000001", "1969-12-31 23:59:59.999999")
            )
          case T.Dec9 | T.SumDec9 =>
            s"${v}.00"
          case T.Dec18 | T.SumDec18 =>
            s"${v}.0000"
          case T.Dec38 =>
            s"${v}.0000000000"
          case _ =>
            v
      Lit(
        if chance(10) then
          None
        else
          Some(s)
        ,
        t
      )

    end related

    private def constant(t: T): Lit =
      if chance(40) then
        related(t)
      else
        safeConst(t)

    private def safeConst(t: T): Lit =
      pick(EdgeTables.valuesOf(t).filterNot(_.contains("NaN"))) match
        case v if chance(10) =>
          Lit(None, t)
        case v =>
          Lit(v, t)

    private val likePatterns = Seq(
      "%",
      "a%",
      "%b",
      "_",
      "a_",
      "a!_b",
      "a!%",
      "100!%",
      "",
      "%!_%",
      "%a%"
    )

    /** A condition over one column, of a kind that has near misses */
    private def atom(cols: List[E.Col]): E =
      val c       = pick(safe(cols))
      val strings = safe(cols).filter(_.t == T.Str)
      val times   = safe(cols).filter(_.t == T.Timestamp)
      def list    = List.fill(1 + r.nextInt(3))(constant(c.t))
      r.nextInt(14) match
        case 12 if safe(cols).exists(_.t == T.Bool) =>
          pick(safe(cols).filter(_.t == T.Bool))
        case 13 if strings.nonEmpty =>
          // Lists of text can differ only in where an item ends
          val items = List.fill(2 + r.nextInt(2))(pick(Seq("a", "A", "ab", "b", "", "null")))
          E.In(pick(strings), items.map(v => Lit(Some(v), T.Str)), r.nextBoolean())
        case 0 | 1 =>
          E.In(c, list, r.nextBoolean())
        case 2 if strings.nonEmpty =>
          E.Like(pick(strings), pick(likePatterns), r.nextBoolean())
        case 3 if strings.nonEmpty =>
          E.LikeEscape(pick(strings), pick(likePatterns), "!", r.nextBoolean())
        case 4 | 5 if sqlOnly =>
          val other = safe(cols).filter(x => x.t == c.t && x != c)
          E.Distinct(
            c,
            if other.nonEmpty && chance(40) then
              pick(other)
            else
              E.Const(constant(c.t))
            ,
            r.nextBoolean()
          )
        case 6 if strings.nonEmpty =>
          regexp(pick(strings))
        case 7 if strings.nonEmpty =>
          val s = pick(strings)
          E.Cmp(pick(cmps), text(s), E.Const(constant(T.Str)))
        case 8 if times.nonEmpty =>
          E.Cmp(
            pick(cmps),
            E.Call("date_part", List(const(pick(parts), T.Str), pick(times)), T.Int64),
            const(pick(Seq("1", "2", "12", "1970", "2024", "0")), T.Int64)
          )
        case 9 =>
          E.IsNull(c, r.nextBoolean())
        case 10 =>
          E.Between(c, E.Const(constant(c.t)), E.Const(constant(c.t)))
        case _ =>
          E.Cmp(pick(cmps), c, E.Const(constant(c.t)))
      end match

    end atom

    // date_part's and date_trunc's
    private val parts = Seq("year", "month", "day", "hour", "minute", "quarter")

    private def regexp(s: E): E = E.Call(
      "regexp_matches",
      List(s, const(pick(Seq("a", "A", "^a", "B$", "^A.")), T.Str)) ++ (
        if chance(70) then
          List(const(pick(Seq("i", "c")), T.Str))
        else
          Nil
      ),
      T.Bool
    )

    /** A function of a string that holds its constants */
    private def text(s: E): E =
      r.nextInt(5) match
        case 0 =>
          E.Call("coalesce", List(s, E.Const(related(T.Str))), T.Str)
        case 1 =>
          E.Call("nullif", List(s, E.Const(related(T.Str))), T.Str)
        case 2 =>
          E.Call(
            "regexp_replace",
            List(s, const(pick(Seq("a", "[ab]", ".", "A")), T.Str), const("x", T.Str)) ++ (
              if chance(70) then
                List(const(pick(Seq("g", "i", "gi", "c")), T.Str))
              else
                Nil
            ),
            T.Str
          )
        case 3 =>
          // Another function here changes the queries of the fixed seeds, and so their floors
          val to = const(pick(Seq("x", "y")), T.Str)
          E.Call("replace", List(s, const("a", T.Str), to), T.Str)
        case _ =>
          E.Call("substring", List(s, const(pick(Seq("1", "2")), T.Int32)), T.Str)

    /** A value to aggregate or to group by */
    private def scalar(cols: List[E.Col]): E =
      val c = pick(safe(cols).filter(_.t != T.Bool))
      c.t match
        case T.Str if chance(70) =>
          text(c)
        case T.Timestamp if chance(60) =>
          val unit = const(pick(parts), T.Str)
          if chance(50) then
            E.Call("date_trunc", List(unit, c), T.Timestamp)
          else
            E.Call("date_part", List(unit, c), T.Int64)
        case t =>
          r.nextInt(4) match
            case 0 =>
              E.Call("coalesce", List(c, E.Const(constant(t))), t)
            case 1 =>
              E.Call("nullif", List(c, E.Const(constant(t))), t)
            case 2 =>
              E.If(atom(cols), c, E.Const(constant(t)))
            case _ if t == T.Int32 && c.name == "k" =>
              E.Arith(pick(Seq("+", "-", "*")), c, const(pick(Seq("1", "2", "-1")), t), t)
            case _ =>
              c
    end scalar

    private val argumentsOf = Map(
      "date_part"      -> (0, parts),
      "date_trunc"     -> (0, parts),
      "regexp_matches" -> (2, Seq("i", "c")),
      "regexp_replace" -> (3, Seq("g", "i", "gi", "c")),
      "replace"        -> (2, Seq("x", "y"))
    )

    /** The things that can be changed in this node alone */
    private def changes(e: E, cols: List[E.Col]): List[E] =
      e match
        case E.Const(Lit(v, t)) =>
          val other = constant(t)
          // The same text in another case, and with a space doubled or added
          val alike = v
            .toList
            .filter(_ => t == T.Str)
            .flatMap(s => List(s.toUpperCase, s.replace(" ", "  "), s"${s} "))
            .filter(s => !v.contains(s))
            .map(s => E.Const(Lit(Some(s), t)))
          List(E.Const(other)) ++ alike ++
            Option.when(t == T.Str)(
              E.Const(
                if v.isEmpty then
                  Lit(Some("null"), t)
                else
                  Lit(None, t)
              )
            )
        case c: E.Col =>
          // The column of this name in another relation, or another column of the type
          val same = cols.filter(x => x.name == c.name && x.t == c.t && x.rel != c.rel)
          if same.nonEmpty then
            same
          else
            safe(cols).filter(x => x.t == c.t && x != c)
        case E.Cmp(op, l, x) =>
          cmps.distinct.filter(_ != op).map(E.Cmp(_, l, x)).toList ++
            Option.when(sqlOnly)(E.Distinct(l, x, op == "="))
        case E.Distinct(l, x, same) =>
          List(
            E.Distinct(l, x, !same),
            E.Cmp(
              if same then
                "="
              else
                "<>"
              ,
              l,
              x
            )
          )
        case E.IsNull(x, n) =>
          List(E.IsNull(x, !n))
        case E.Between(x, lo, hi) =>
          List(E.Between(x, hi, lo), E.And(E.Cmp(">", x, lo), E.Cmp("<=", x, hi)))
        case E.In(x, vs, n) =>
          val texts = vs.flatMap(_.text)
          List(
            E.In(x, vs, !n),
            E.In(
              x,
              if vs.contains(Lit(None, x.t)) && vs.size > 1 then
                vs.filter(_.text.nonEmpty)
              else
                vs :+ Lit(None, x.t)
              ,
              n
            ),
            E.In(x, vs :+ constant(x.t), n)
          ).filter {
            case E.In(_, Nil, _) =>
              false
            case _ =>
              true
          } ++
            // The items as one
            Option.when(x.t == T.Str && texts.size > 1)(
              E.In(x, List(Lit(Some(texts.mkString(",")), T.Str)), n)
            )
        case E.Like(x, p, n) =>
          List(E.Like(x, p, !n), E.Like(x, pick(likePatterns), n), E.LikeEscape(x, p, "!", n))
        case E.LikeEscape(x, p, esc, n) =>
          List(E.LikeEscape(x, p, esc, !n), E.Like(x, p, n))
        case E.And(l, x) =>
          List(E.Or(l, x), l, x)
        case E.Or(l, x) =>
          List(E.And(l, x), l, x)
        case E.Not(x) =>
          List(x)
        case E.Arith(op, l, x, T.Int32) =>
          Seq("+", "-", "*").filter(_ != op).map(E.Arith(_, l, x, T.Int32)).toList
        case E.Call(f, args, t) if argumentsOf.contains(f) && argumentsOf(f)._1 < args.size =>
          val (i, values) = argumentsOf(f)
          values
            .map(v => E.Const(Lit(Some(v), T.Str)))
            .filter(_ != args(i))
            .map(v => E.Call(f, args.updated(i, v), t))
            .toList ++ Option.when(i >= 2 && f.startsWith("regexp"))(E.Call(f, args.take(i), t))
        case _ =>
          Nil

    /** Constants and columns that aren't the function's input keep their values */
    private def changeable(e: E): List[(E, Int)] =
      e match
        case E.Call(f, args, _) if argumentsOf.contains(f) =>
          val (i, _) = argumentsOf(f)
          args
            .zipWithIndex
            .filter((a, k) =>
              k == (
                if i == 0 then
                  1
                else
                  0
              )
            )
        case E.Call("substring", args, _) =>
          List(args.head -> 0)
        case E.If(_, _, _) | E.Call(_, _, _) =>
          e.children.zipWithIndex
        case E.Arith(_, _, _, _) =>
          Nil
        case _ =>
          e.children.zipWithIndex

    /** The expression with one thing changed, at any depth. The same when nothing can change */
    protected def near(e: E, cols: List[E.Col]): E =
      val inside = changeable(e).map((c, i) =>
        () => e.withChildren(e.children.updated(i, near(c, cols)))
      )
      val here = changes(e, cols).filter(_ != e).map(x => () => x)
      e match
        // A condition's own changes first: those of its operands are found by chance too
        case _ if here.nonEmpty && (inside.isEmpty || chance(60)) =>
          pick(here)()
        case _ if inside.nonEmpty =>
          pick(inside)()
        case _ =>
          e

    private def condition(cols: List[E.Col]): E =
      if chance(75) then
        atom(cols)
      else if chance(50) then
        E.And(atom(cols), atom(cols))
      else
        E.Or(atom(cols), atom(cols))

    private def hasColumn(e: E): Boolean =
      var found = false
      e.foreach {
        case _: E.Col =>
          found = true
        case _ =>
      }
      found

    /** count, min, or max of the expression, or a sum of a column that can be added */
    private def aggregateOf(cols: List[E.Col]): Agg =
      val additive = safe(cols).filter(c => Set("k", "i", "p", "m").contains(c.name))
      val a        =
        r.nextInt(6) match
          case 0 =>
            Agg("count", None, false, T.Int64)
          case 1 =>
            val c = pick(additive)
            val t =
              c.t match
                case T.Dec9 =>
                  T.SumDec9
                case T.Dec18 =>
                  T.SumDec18
                case _ =>
                  T.Int64
            val arg =
              if chance(50) then
                E.If(atom(cols), c, E.Const(Lit(None, c.t)))
              else
                c
            Agg("sum", Some(arg), chance(40), t)
          case 2 =>
            Agg("count", Some(E.If(condition(cols), const("1", T.Int32), nothing)), false, T.Int64)
          case 3 =>
            // A constant, next to constants of other types
            val l = related(pick(constantTypes))
            Agg(pick(Seq("min", "max")), Some(E.Const(l)), false, l.t)
          case 4 =>
            Agg("count", Some(scalar(cols)), chance(50), T.Int64)
          case _ =>
            val e = scalar(cols)
            Agg(pick(Seq("min", "max")), Some(e), false, e.t)
      if sqlOnly && chance(50) then
        a.copy(filter = Some(condition(cols)))
      else
        a

    end aggregateOf

    private val nothing = E.Const(Lit(None, T.Int32))

    private val constantTypes = Seq(
      T.Int32,
      T.Int64,
      T.Float64,
      T.Dec9,
      T.Dec18,
      T.Str,
      T.Bool,
      T.Date,
      T.Timestamp
    )

    private def nearAggregate(a: Agg, cols: List[E.Col]): Agg =
      def filter =
        a.filter match
          case Some(f) if chance(80) =>
            Some(near(f, cols))
          case Some(_) =>
            None
          case None =>
            Option.when(sqlOnly)(atom(cols))
      a.arg match
        case Some(E.Const(l)) if a.fn != "count" =>
          val other = related(pick(constantTypes))
          a.copy(arg = Some(E.Const(other)), t = other.t)
        case Some(c: E.Col) if Set("sum", "count").contains(a.fn) && chance(60) =>
          a.copy(distinct = !a.distinct)
        case Some(E.If(c, x, y)) if chance(70) =>
          a.copy(arg = Some(E.If(near(c, cols), x, y)))
        case Some(e) if a.fn != "sum" && chance(70) =>
          near(e, cols) match
            case x if x.t == a.t || a.fn == "count" =>
              a.copy(arg = Some(x))
            case _ =>
              a
        case _ if a.filter.nonEmpty || chance(50) =>
          a.copy(filter = filter)
        case _ =>
          a

    private def named(a: Agg): (String, Agg) = fresh("a") -> a

    private def aggregates(): Query =
      val src  = tables()
      val cols = src.columns
      val aggs = List
        .fill(1 + r.nextInt(2))(aggregateOf(cols))
        .flatMap { a =>
          val misses = List.fill(1 + r.nextInt(2))(nearAggregate(a, cols))
          r.shuffle(a :: misses)
        }
      val keys =
        if chance(50) then
          Nil
        else
          List(fresh("g") -> (pick(safe(cols).filter(c => few(c.name))): E))
      Query(src, Option.when(chance(15))(atom(cols)), Body.Aggregate(keys, aggs.map(named), None))

    private val few = Set("k", "f", "p", "s", "b")

    private def groupKeys(): Query =
      val src  = tables()
      val cols = src.columns
      val e    =
        if chance(50) then
          condition(cols)
        else
          scalar(cols)
      val keys = (e :: List.fill(1 + r.nextInt(2))(near(e, cols))).filter(hasColumn)
      val aggs = List.fill(1 + r.nextInt(2))(aggregateOf(cols))
      Query(
        src,
        Option.when(chance(15))(atom(cols)),
        Body.Aggregate(
          (
            if keys.isEmpty then
              List(column(src, "k"))
            else
              r.shuffle(keys)
          ).map(k => fresh("g") -> k),
          (aggs ++ Option.when(chance(50))(nearAggregate(aggs.head, cols))).map(named),
          None
        )
      )

    private def windows(): Query =
      val src   = table()
      val cols  = src.columns
      val id    = WindowKey(column(src, "id"), false, false)
      def key() = WindowKey(
        if chance(40) then
          scalar(cols)
        else
          pick(safe(cols))
        ,
        r.nextBoolean(),
        r.nextBoolean()
      )
      val order     = key()
      val partition =
        if chance(50) then
          List(
            if chance(50) then
              atom(cols)
            else
              pick(safe(cols).filter(c => few(c.name)))
          )
        else
          Nil
      val w: E.Window =
        r.nextInt(4) match
          case 0 =>
            E.Window(
              pick(Seq("rank", "dense_rank")),
              Nil,
              partition,
              List(order),
              Frame.Default,
              T.Int64
            )
          case 1 =>
            val arg = E.If(atom(cols), const("1", T.Int32), nothing)
            E.Window("count", List(arg), partition, List(order), Frame.Default, T.Int64)
          case 2 =>
            val arg = scalar(cols)
            E.Window(
              pick(Seq("min", "max")),
              List(arg),
              partition,
              List(order),
              Frame.Default,
              arg.t
            )
          case _ =>
            // Which row is first is defined only under a total order
            val arg = pick(safe(cols).filter(_.t != T.Bool))
            val f   = pick(Seq("first_value", "last_value", "nth_value"))
            E.Window(
              f,
              if f == "nth_value" then
                List(arg, const("2", T.Int32))
              else
                List(arg)
              ,
              partition,
              List(order, id),
              if chance(50) then
                Frame.Rows(pick(Seq(None, Some(-2))), pick(Seq(None, Some(0), Some(1))))
              else
                Frame.Default
              ,
              arg.t,
              ignoreNulls = sqlOnly && chance(60)
            )
      val all = w :: List.fill(1 + r.nextInt(2))(nearWindow(w, cols))
      Query(
        src,
        Option.when(chance(15))(atom(cols)),
        Body.Select(
          (column(src, "id") :: r.shuffle(all)).map(e => fresh("w") -> e),
          distinct = false
        )
      )

    end windows

    private def nearWindow(w: E.Window, cols: List[E.Col]): E.Window =
      val k        = w.order.head
      val isOffset = Set("first_value", "last_value", "nth_value").contains(w.fn)
      val options  =
        List(
          Some(w.copy(order = k.copy(nullsFirst = !k.nullsFirst) :: w.order.tail)),
          Some(w.copy(order = k.copy(desc = !k.desc) :: w.order.tail)),
          Some(w.copy(order = k.copy(e = near(k.e, cols)) :: w.order.tail)),
          Option.when(w.partition.nonEmpty)(w.copy(partition = w.partition.map(near(_, cols)))),
          Option.when(isOffset && sqlOnly)(w.copy(ignoreNulls = !w.ignoreNulls)),
          Option.when(isOffset && sqlOnly)(w.copy(ignoreNulls = !w.ignoreNulls)),
          Option.when(w.args.nonEmpty && !isOffset)(
            near(w.args.head, cols) match
              case x if x.t == w.args.head.t =>
                w.copy(args = x :: w.args.tail)
              case _ =>
                w
          )
        ).flatten
      pick(options)

    /** An OR whose branches share conjuncts, or near misses of them */
    private def or(cols: List[E.Col]): E =
      val shared      = atom(cols)
      def branch(): E =
        val rest = List.fill(r.nextInt(3))(atom(cols))
        val mine =
          if chance(60) then
            shared
          else
            near(shared, cols)
        r.shuffle(mine :: rest).reduceLeft(E.And(_, _))
      List.fill(2 + r.nextInt(2))(branch()).reduceLeft(E.Or(_, _))

    private def branches(): Query =
      val l    = table()
      val rt   = table()
      val join = chance(60)
      val src  =
        if join then
          val key: E = E.Cmp("=", column(l, "k"), column(rt, "k"))
          if chance(40) then
            val on = or(l.columns ++ rt.columns)
            Source.Join(
              pick(Seq(JoinType.Inner, JoinType.Left, JoinType.Right, JoinType.Full)),
              l,
              rt,
              Some(E.And(key, on))
            )
          else
            Source.Join(pick(Seq(JoinType.Inner, JoinType.Inner, JoinType.Left)), l, rt, Some(key))
        else
          l
      val cols  = src.columns
      val where =
        r.nextInt(4) match
          case 0 =>
            or(cols)
          case 1 =>
            E.Or(
              E.And(atom(cols), E.Cmp("=", pick(cols.filter(_.name == "k")), column(l, "k"))),
              or(cols)
            )
          case _ =>
            // Beside a subquery, and inside one
            val s    = Source.Table(pick(Seq("t1", "t2")), fresh("s"))
            val link = E.Cmp("=", column(s, "k"), column(l, "k"))
            val in   =
              if chance(50) then
                E.And(link, or(s.columns))
              else
                // The correlation is in every branch
                val a = atom(s.columns)
                E.Or(E.And(link, a), E.And(link, near(a, s.columns)))
            val sub = E.Exists(
              Query(s, Some(in), Body.Select(List(fresh("c") -> column(s, "id")), false)),
              chance(30)
            )
            E.And(or(cols), sub)
      val items =
        List("k", "id", "s").map(n => fresh("c") -> (column(l, n): E)) ++
          Option.when(join)(fresh("c") -> (column(rt, "id"): E))
      Query(src, Some(where), Body.Select(items, false))

    end branches

    private val cteColumns = Seq("k", "f", "p", "s", "i", "u", "b", "t", "l")

    /** Readers of one CTE, each with a filter of its own */
    private def readers(): Query =
      val base    = tables()
      val grouped = chance(25)
      val body    =
        if grouped then
          Query(
            base,
            Option.when(chance(30))(atom(base.columns)),
            Body.Aggregate(
              List("k", "s").map(n => fresh("c") -> (column(base, n): E)),
              List(fresh("a") -> Agg("count", None, false, T.Int64)),
              None
            )
          )
        else
          val names = ("k" :: "id" :: "s" :: List.fill(2)(pick(cteColumns))).distinct
          Query(
            base,
            Option.when(chance(30))(atom(base.columns)),
            Body.Select(names.map(n => fresh("c") -> (column(base, n): E)), distinct = chance(15))
          )
      val name                     = fresh("cte")
      val k                        = body.outputs.head.name
      def reader(): Source         = Source.Shared(name, body, fresh("v"))
      val a                        = reader()
      val b                        = reader()
      def onto(e: E, s: Source): E =
        val rel = s.columns.head.rel
        e.transform { case c: E.Col =>
          E.Col(rel, c.name, c.ct, c.use)
        }
      val f                       = condition(a.columns)
      val g                       = near(f, a.columns)
      val fa                      = f
      val fb                      = onto(g, b)
      def select(s: Source, w: E) = Query(
        s,
        Some(w),
        Body.Select(s.columns.take(3).map(c => fresh("c") -> (c: E)), false)
      )
      r.nextInt(5) match
        case 0 | 1 =>
          val kind = pick(Seq(JoinType.Inner, JoinType.Inner, JoinType.Left, JoinType.Cross))
          val on   = Option.when(kind != JoinType.Cross)(E.Cmp("=", column(a, k), column(b, k)): E)
          Query(
            Source.Join(kind, a, b, on),
            Some(E.And(fa, fb)),
            Body.Select(
              (a.columns.take(2) ++ b.columns.take(2)).map(c => fresh("c") -> (c: E)),
              false
            )
          )
        case 2 =>
          Query(
            Source.Empty,
            None,
            Body.SetOp(
              pick(Seq("union", "intersect", "except")),
              chance(60),
              select(a, fa),
              select(b, fb)
            )
          )
        case 3 =>
          val sub = Query(
            b,
            Some(E.And(E.Cmp("=", column(b, k), column(a, k)), fb)),
            Body.Select(List(fresh("c") -> column(b, k)), false)
          )
          val e = E.Exists(sub, chance(40))
          select(
            a,
            if chance(50) then
              E.And(fa, e)
            else
              e
          )
        case _ =>
          // Three readers
          val c = reader()
          val q = select(c, onto(near(f, a.columns), c))
          val d = Source.Derived(q, fresh("q"))
          Query(
            Source.Join(
              JoinType.Inner,
              Source.Join(JoinType.Inner, a, b, Some(E.Cmp("=", column(a, k), column(b, k)))),
              d,
              Some(E.Cmp("=", column(a, k), d.columns.head))
            ),
            Some(E.And(fa, fb)),
            Body.Aggregate(Nil, List(named(Agg("count", None, false, T.Int64))), None)
          )
      end match

    end readers

    /** Scalar subqueries over one table, with near misses of one filter */
    private def scalars(): Query =
      val t      = pick(Seq("t1", "t2"))
      val first  = Source.Table(t, fresh("s"))
      val common = Option.when(chance(60))(atom(first.columns))
      val f      = condition(first.columns)
      val agg    = aggregateOf(first.columns).copy(filter = None)
      val subs   =
        List.tabulate(2 + r.nextInt(2)) { i =>
          val s        = new Source.Table(t, fresh("s"))
          def on(e: E) = e.transform { case c: E.Col =>
            E.Col(s.alias, c.name, c.ct, c.use)
          }
          val own =
            if i == 0 then
              f
            else
              near(f, first.columns)
          val a =
            if chance(50) then
              agg
            else
              nearAggregate(agg, first.columns).copy(filter = None)
          E.Scalar(
            Query(
              s,
              Some((common.toList :+ own).map(on).reduceLeft(E.And(_, _))),
              Body.Aggregate(Nil, List(named(a.mapExprs(on))), None)
            ),
            a.t
          )
        }
      Query(
        Source.Table("one", fresh("r")),
        None,
        Body.Select(subs.map(s => fresh("c") -> s), false)
      )

    end scalars

    /**
      * Correlated scalar subqueries of at most one row per outer row, side by side: an item of the
      * row, near misses of it, and aggregates over the same rows. Over no rows an item is NULL even
      * when it is a constant, and an aggregate has the value of an empty group
      */
    def correlatedScalars(): Query =
      val outer = table()
      val t     = pick(Seq("t1", "t2", "one", "none"))
      val first = new Source.Table(t, fresh("s"))
      val cols  = first.columns
      // `id` is unique, and k and i have values that aren't ids, and NULL
      val key     = column(outer, pick(Seq("id", "k", "k", "i")))
      val own     = Option.when(chance(50))(atom(cols))
      def item: E =
        r.nextInt(6) match
          case 0 =>
            E.Const(safeConst(pick(setTypes)))
          case 1 =>
            val c = pick(safe(cols))
            E.Call("coalesce", List(c, E.Const(constant(c.t))), c.t)
          case 2 =>
            E.IsNull(pick(safe(cols)), r.nextBoolean())
          case 3 =>
            E.If(atom(cols), E.Const(safeConst(T.Int32)), E.Const(safeConst(T.Int32)))
          case 4 =>
            atom(cols)
          case _ =>
            scalar(cols)
      def subquery(body: Either[E, Agg]): E =
        val s        = new Source.Table(t, fresh("s"))
        def on(e: E) = e.transform { case c: E.Col =>
          E.Col(s.alias, c.name, c.ct, c.use)
        }
        val matching = E.Cmp("=", column(s, "id"), key)
        val local    = own.map(x =>
          on(
            if chance(50) then
              x
            else
              near(x, cols)
          )
        )
        val where = local.foldLeft(matching: E)(E.And(_, _))
        body match
          case Left(e) =>
            E.Scalar(Query(s, Some(where), Body.Select(List(fresh("c") -> on(e)), false)), e.t)
          case Right(a) =>
            E.Scalar(
              Query(s, Some(where), Body.Aggregate(Nil, List(named(a.mapExprs(on))), None)),
              a.t
            )
      val e    = item
      val subs = List(
        subquery(Left(e)),
        subquery(
          Left(
            if chance(50) then
              near(e, cols)
            else
              item
          )
        ),
        subquery(Right(aggregateOf(cols).copy(filter = None)))
      )
      val tested = pick(subs)
      val where  =
        r.nextInt(4) match
          case 0 =>
            Some(E.IsNull(tested, r.nextBoolean()))
          case 1 =>
            Some(E.Or(atom(outer.columns), E.IsNull(tested, r.nextBoolean())))
          case _ =>
            None
      val items = subs.map { x =>
        fresh("c") -> (
          if chance(25) then
            E.If(
              E.IsNull(x, r.nextBoolean()),
              E.Const(Lit(Some("1"), T.Int32)),
              E.Const(Lit(Some("2"), T.Int32))
            )
          else
            x
        )
      }
      Query(outer, where, Body.Select((fresh("c") -> column(outer, "id")) :: items, false))

    end correlatedScalars

    /**
      * The distinct values and the rows of a correlated scalar subquery that adds `random()` to
      * `count(*)`: each outer row draws its own value, also where the subquery matches no row, so
      * the two counts are equal
      */
    def volatileScalars(): Query =
      val outer = table()
      val s     = new Source.Table(pick(Seq("t1", "t2", "one", "none")), fresh("s"))
      // On a unique key: DuckDB's optimizer runs the subquery once per distinct key, which would
      // share one value among the rows of a key
      val name  = "id"
      val n     = E.Aggregated(Agg("count", None, distinct = false, T.Int64))
      val value = E.Arith("+", E.Cast(n, T.Float64), E.Call("random", Nil, T.Float64), T.Float64)
      val where =
        E.Cmp("=", column(s, name), column(outer, name)) ::
          List(atom(s.columns)).filter(_ => chance(40))
      val sub = Query(
        s,
        Some(where.reduceLeft(E.And(_, _))),
        Body.Select(List(fresh("c") -> value), false)
      )
      val v    = fresh("v")
      val rows = Query(
        outer,
        Option.when(chance(30))(atom(outer.columns)),
        Body.Select(List(v -> E.Scalar(sub, T.Float64)), false)
      )
      val q = new Source.Derived(rows, fresh("q"))
      val c = E.Col(q.alias, v, T.Float64, Use.Any)
      Query(
        q,
        None,
        Body.Aggregate(
          Nil,
          List(
            fresh("n") -> Agg("count", Some(c), distinct = true, T.Int64),
            fresh("m") -> Agg("count", None, distinct = false, T.Int64)
          ),
          None
        )
      )

    end volatileScalars

    /**
      * Correlated subqueries without GROUP BY whose item is an expression over an aggregate, as
      * scalars and in EXISTS. They return a row also over no rows. A correlation may compare the
      * outer column with a constant that the item has too
      */
    def aggregated(): Query =
      val outer   = table()
      val t       = pick(Seq("t1", "t2", "one", "none"))
      val first   = new Source.Table(t, fresh("s"))
      val cols    = first.columns
      val one     = const("1", T.Int32)
      def item: E =
        val a = E.Aggregated(aggregateOf(cols).copy(filter = None))
        val n = E.Aggregated(Agg("count", None, distinct = false, T.Int64))
        r.nextInt(7) match
          case 0 =>
            a
          case 1 =>
            E.IsNull(a, r.nextBoolean())
          case 2 =>
            E.Call("coalesce", List(a, E.Const(safeConst(a.t))), a.t)
          case 3 =>
            E.If(E.IsNull(a, r.nextBoolean()), one, const("2", T.Int32))
          case 4 =>
            E.Cmp(pick(Seq("=", ">", "<>")), n, const(pick(Seq("0", "1")), T.Int64))
          case _ =>
            E.Arith(pick(Seq("+", "-", "*")), n, const(pick(Seq("1", "1", "2")), T.Int64), T.Int64)
      val name  = pick(Seq("k", "k", "i", "s"))
      val key   = E.Cmp("=", column(first, name), column(outer, name))
      val where =
        (
          if chance(30) then
            List(E.Cmp("=", one, column(outer, "k")))
          else
            Nil
        ) ++ List(key).filter(_ => chance(70)) ++ List(atom(cols)).filter(_ => chance(40))
      val correlated =
        if where.exists(E.Cmp("=", one, column(outer, "k")) == _) || where.contains(key) then
          where
        else
          key :: where
      def subquery(e: E, where: List[E]): Query =
        val s        = new Source.Table(t, fresh("s"))
        def on(e: E) = e.transform { case E.Col(first.alias, n, ct, use) =>
          E.Col(s.alias, n, ct, use)
        }
        Query(
          s,
          Some(where.map(on).reduceLeft(E.And(_, _))),
          Body.Select(List(fresh("c") -> on(e)), false)
        )
      val e      = item
      val values = List(e, item).map(x => E.Scalar(subquery(x, correlated), x.t))
      // Over outer columns only, a condition could be a HAVING, which the engine rejects
      val inner  = correlated.filter(_ != E.Cmp("=", one, column(outer, "k")))
      val exists = E.Exists(
        subquery(
          item,
          if inner.contains(key) then
            inner
          else
            key :: inner
        ),
        r.nextBoolean()
      )
      val cond =
        r.nextInt(4) match
          case 0 =>
            Some(exists)
          case 1 =>
            Some(E.Or(atom(outer.columns), exists))
          case 2 =>
            Some(E.IsNull(values.head, r.nextBoolean()))
          case _ =>
            None
      Query(
        outer,
        cond,
        Body.Select(
          List(fresh("c") -> column(outer, "id")) ++ values.map(fresh("c") -> _) ++
            List(fresh("c") -> exists).filter(_ => chance(40)),
          false
        )
      )

    end aggregated

    /** One aggregation, in FROM and again in an IN subquery that keeps some of its groups */
    private def sameGroups(): Query =
      val t   = pick(Seq("t1", "t2"))
      val k   = pick(Seq("k", "s", "f"))
      val a   = new Source.Table(t, fresh("r"))
      val b   = new Source.Table(t, fresh("s"))
      val agg = pick(
        Seq(
          Agg("sum", Some(column(a, "k")), false, T.Int64),
          Agg("sum", Some(column(a, "p")), false, T.SumDec9),
          Agg("sum", Some(column(a, "i")), false, T.Int64),
          Agg("max", Some(column(a, "l")), false, T.Int64),
          Agg("count", None, false, T.Int64)
        )
      )
      val first  = agg.copy(distinct = agg.fn == "sum" && chance(50))
      val second =
        val x =
          if agg.fn == "sum" && chance(50) then
            first.copy(distinct = !first.distinct)
          else
            first
        x.mapExprs(
          _.transform { case c: E.Col =>
            E.Col(b.alias, c.name, c.ct, c.use)
          }
        )
      val n     = fresh("a")
      val limit = E.Const(
        Lit(
          Some(
            if agg.t == T.SumDec9 then
              pick(Seq("0.00", "1.00", "2.50"))
            else
              pick(Seq("0", "1", "2"))
          ),
          agg.t
        )
      )
      val groups = Query(
        b,
        None,
        Body.Aggregate(
          List(fresh("g") -> column(b, k)),
          List(n          -> second),
          Some(E.Cmp(pick(Seq(">", ">=", "<>")), new E.Col("", n, second.t, Use.Any), limit))
        )
      )
      // The keys alone
      val d     = Source.Derived(groups, fresh("q"))
      val sub   = Query(d, None, Body.Select(List(fresh("c") -> d.columns.head), false))
      val where = E.InQuery(column(a, k), sub, chance(25))
      Query(
        a,
        Some(where),
        // At the grain of the subquery, or a finer one
        Body.Aggregate(
          (k :: pick(List(Nil, List("b"), List("f"), List("p")).map(_.filter(_ != k)))).map(x =>
            fresh("g") -> column(a, x)
          ),
          List(named(first)),
          None
        )
      )

    end sameGroups

    /** A row with another row of the same key that differs in a column */
    private def selfJoin(): Query =
      val t      = pick(Seq("t1", "t2"))
      val a      = Source.Table(t, fresh("r"))
      val b      = Source.Table(t, fresh("s"))
      val k      = pick(Seq("k", "s", "f", "p"))
      val x      = pick(Seq("id", "k", "p", "s", "i").filter(_ != k))
      val keys   = E.Cmp("=", column(b, k), column(a, k))
      val other  = E.Cmp(pick(Seq("<>", "<>", "<>", "<", "=")), column(b, x), column(a, x))
      val join   = E.And(keys, other)
      val filter = Option.when(chance(30))(atom(b.columns))
      val on     = (join :: filter.toList).reduceLeft(E.And(_, _))
      val items  = List("k", "id").map(n => fresh("c") -> (column(a, n): E))
      r.nextInt(3) match
        case 0 =>
          val sub = Query(b, Some(on), Body.Select(List(fresh("c") -> column(b, "id")), false))
          Query(a, Some(E.Exists(sub, chance(40))), Body.Select(items, false))
        case 1 =>
          Query(
            Source.Join(JoinType.Inner, a, b, Some(on)),
            None,
            Body.Select(List(fresh("c") -> column(a, k)), chance(70))
          )
        case _ =>
          val o   = Source.Table(pick(Seq("t1", "t2")), fresh("o"))
          val sub = Query(
            Source.Join(JoinType.Inner, a, b, Some(on)),
            None,
            Body.Select(List(fresh("c") -> column(a, k)), false)
          )
          Query(
            o,
            Some(E.InQuery(column(o, k), sub, chance(25))),
            Body.Select(List("k", "id").map(n => fresh("c") -> (column(o, n): E)), false)
          )

    end selfJoin

    /** A chain of set operations, the left operand of each as one pipeline in flow */
    private def piped(n: Int, types: List[T]): Query =
      if n == 0 then
        setOp(1, types, 0)
      else
        val left = piped(n - 1, types)
        Query(
          Source.Empty,
          None,
          Body.SetOp(
            pick(Seq("union", "intersect", "except")),
            chance(50),
            if chance(20) then
              ordered(left)
            else
              left
            ,
            setOp(
              1,
              types,
              if chance(30) then
                1
              else
                0
            )
          ),
          piped = true
        )

    /** A cast that may fail beside its twin, where every row is read */
    private def casts(): Query =
      val src = Source.Table(pick(Seq("t1", "t2", "one")), fresh("r"))
      val c   = column(src, pick(Seq("s", "l", "i")))
      val to  =
        c.name match
          case "i" =>
            T.Int64
          case _ =>
            T.Int32
      val twins =
        if sqlOnly then
          List[E](E.TryCast(c, to), E.Cast(c, to))
        else
          List[E](E.Cast(c, to))
      val f = pick(Seq("min", "max"))
      Query(
        src,
        None,
        Body.Aggregate(
          Nil,
          r.shuffle(twins).take(1 + r.nextInt(2)).map(e => named(Agg(f, Some(e), false, to))),
          None
        )
      )

  end Sharing

end SharingGenerator
