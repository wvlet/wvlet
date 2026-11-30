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
import wvlet.uni.test.check.Params

import scala.util.Random

/**
  * Generates queries whose result SQL defines: no volatile function, no order-dependent aggregate,
  * LIMIT only under an order of every column, and no expression that can fail (see
  * [[QueryGenerator.failing]])
  */
object QueryGenerator:
  /** A query of any shape */
  val query: Gen[Query] = Gen { p =>
    Builder(p.rng).query(2)
  }

  /**
    * One select item that may fail, over one table without a filter: there, no order of evaluation
    * can decide which rows it runs on
    */
  val failing: Gen[Query] = Gen { p =>
    Builder(p.rng).failing()
  }

  def fromSeed(seed: Long): Query =
    // Mix the seed, since the first draws of neighboring Random seeds are close
    val rng = Random(scala.util.hashing.byteswap64(seed))
    val gen =
      if rng.nextInt(8) == 0 then
        failing
      else
        query
    gen(Params(rng, 8))

  private class Builder(r: Random):
    private var names                         = 0
    private def fresh(prefix: String): String =
      names += 1
      s"${prefix}${names}"

    private def pick[A](xs: Seq[A]): A = xs(r.nextInt(xs.size))
    private def chance(percent: Int)   = r.nextInt(100) < percent
    private def comparable(c: E.Col)   = c.use == Use.Any

    private val tableChoices = Seq.fill(10)("t1") ++ Seq.fill(7)("t2") ++ Seq("one", "none")

    def query(depth: Int): Query =
      val src   = source(depth)
      val cols  = src.columns
      val where = Option.when(chance(45))(bool(cols, 2))
      val body  =
        if chance(45) then
          aggregate(cols)
        else
          select(cols)
      ordered(Query(src, where, body))

    /** With an ORDER BY, and a LIMIT when the order is of every column */
    private def ordered(q: Query): Query =
      val outs                  = q.outputs
      val sortable              = outs.filter(_.use == Use.Any)
      def keys(os: Seq[Output]) = r
        .shuffle(os)
        .toList
        .map(o => SortKey(o.name, r.nextBoolean(), r.nextBoolean()))
      if sortable.isEmpty || !chance(35) then
        q
      else if sortable.size == outs.size && chance(60) then
        q.copy(order = keys(outs), limit = Some(r.nextInt(6)))
      else
        q.copy(order = keys(sortable.take(1 + r.nextInt(sortable.size))))

    private def leaf(depth: Int): Source =
      if depth > 0 && chance(30) then
        Source.Derived(query(depth - 1), fresh("q"))
      else
        val t = pick(tableChoices)
        Source.Table(t, fresh("r"))

    private def source(depth: Int): Source =
      val left  = leaf(depth)
      val joins =
        r.nextInt(10) match
          case 0 | 1 | 2 | 3 | 4 =>
            0
          case 5 | 6 | 7 | 8 =>
            1
          case _ =>
            2
      (0 until joins).foldLeft(left)((l, _) => join(l, leaf(depth - 1)))

    private def join(l: Source, rt: Source): Source =
      val kind = pick(
        Seq(
          JoinType.Inner,
          JoinType.Inner,
          JoinType.Left,
          JoinType.Left,
          JoinType.Right,
          JoinType.Full,
          JoinType.Cross
        )
      )
      val pairs =
        for
          a <- l.columns
          if comparable(a)
          b <- rt.columns
          if comparable(b) && a.t == b.t
        yield (a, b)
      if kind == JoinType.Cross || pairs.isEmpty then
        Source.Join(JoinType.Cross, l, rt, None)
      else
        val keys = (0 to r.nextInt(2)).map { _ =>
          // Mostly keys with few values, so that joins return rows
          val few = pairs.filter((a, b) =>
            a.name == b.name && Set("k", "f", "p", "b", "s").contains(a.name)
          )
          val (a, b) = pick(
            if few.nonEmpty && chance(70) then
              few
            else
              pairs
          )
          E.Cmp("=", a, b): E
        }
        val residual =
          if chance(25) then
            Seq(bool(l.columns ++ rt.columns, 1))
          else
            Nil
        Source.Join(kind, l, rt, Some((keys ++ residual).reduceLeft(E.And(_, _))))

    end join

    private def select(cols: List[E.Col]): Body =
      val distinct = chance(20)
      val items    =
        List.fill(1 + r.nextInt(4)) {
          val e =
            if !distinct && chance(15) then
              pick(cols)
            else
              val usable = cols.filter(comparable)
              if usable.isEmpty then
                pick(cols)
              else if !distinct && chance(10) then
                divided(usable).getOrElse(value(usable, 2))
              else
                value(usable, 2)
          (fresh("c"), e)
        }
      Body.Select(items, distinct && items.forall((_, e) => Query.useOf(e) == Use.Any))

    /** A quotient by a constant other than zero */
    private def divided(cols: List[E.Col]): Option[E] = Option
      .when(cols.exists(_.name == "k"))(pick(cols.filter(_.name == "k")))
      .map(k => E.Arith("/", k, E.Const(Lit(Some(pick(Seq("2", "-3", "7"))), T.Int32)), T.Float64))

    private def aggregate(cols: List[E.Col]): Body =
      val usable = cols.filter(comparable)
      val keys   =
        if usable.isEmpty || chance(25) then
          Nil
        else
          List.fill(1 + r.nextInt(2)) {
            val e =
              if chance(75) then
                pick(usable)
              else
                value(usable, 1)
            (fresh("g"), e)
          }
      val aggs = List.fill(1 + r.nextInt(3))(agg(cols))
      val outs = Query(Source.Table("one", "x"), None, Body.Aggregate(keys, aggs, None))
        .outputs
        .filter(_.use == Use.Any)
        .map(o => new E.Col("", o.name, o.t, o.use))
      val having = Option.when(outs.nonEmpty && chance(30))(bool(outs, 1))
      Body.Aggregate(keys, aggs, having)

    private def agg(cols: List[E.Col]): (String, Agg) =
      val usable = cols.filter(comparable)
      // Columns and types whose sums neither overflow nor depend on the order
      val additive = cols.filter(c =>
        comparable(c) && !c.t.sql.startsWith("decimal(38") &&
          Set("k", "i", "f", "p", "m").contains(c.name)
      )
      val small                = additive.filter(c => Set("k", "f", "p").contains(c.name))
      def count: (String, Agg) =
        if chance(40) then
          (fresh("n"), Agg("count", None, distinct = false, T.Int64))
        else
          val d = chance(40)
          val e =
            if usable.isEmpty then
              pick(cols)
            else
              pick(usable)
          (
            fresh("n"),
            Agg(
              "count",
              Some(e),
              d && comparable(e) && !KnownDifferences.countDistinctAvoids(e),
              T.Int64
            )
          )
      r.nextInt(5) match
        case 0 | 1 =>
          count
        case 2 if additive.nonEmpty =>
          val c = pick(additive)
          val t =
            if c.t.isInteger then
              T.Int64
            else if c.t == T.Dec9 then
              T.SumDec9
            else if c.t == T.Dec18 then
              T.SumDec18
            else
              c.t
          (fresh("sum"), Agg("sum", Some(c), chance(20), t))
        case 3 if small.nonEmpty =>
          (fresh("avg"), Agg("avg", Some(pick(small)), distinct = false, T.Float64))
        case 4 if usable.nonEmpty =>
          val ok = usable.filterNot(c => KnownDifferences.minMaxAvoids(c))
          if ok.isEmpty then
            count
          else
            val c = pick(ok)
            val f = pick(Seq("min", "max"))
            (fresh(f), Agg(f, Some(c), distinct = false, c.t))
        case _ =>
          count
    end agg

    /** A constant of the type: usually an edge value of a column of the type */
    private def const(t: T): Lit =
      if chance(5) then
        Lit(None, t)
      else
        Lit(pick(EdgeTables.valuesOf(t)), t)

    private def ofType(cols: List[E.Col], t: T, depth: Int): E =
      val cs = cols.filter(c => c.t == t && comparable(c))
      if cs.nonEmpty && (depth == 0 || chance(60)) then
        pick(cs)
      else if depth > 0 && cs.nonEmpty then
        compound(cols, t, depth)
      else
        E.Const(const(t))

    private def value(cols: List[E.Col], depth: Int): E =
      val t = pick(cols).t
      if t == T.Bool && depth > 0 then
        bool(cols, depth)
      else if depth > 0 && chance(40) then
        compound(cols, t, depth)
      else
        pick(cols.filter(_.t == t))

    private def compound(cols: List[E.Col], t: T, depth: Int): E =
      val d = depth - 1
      t match
        case T.Bool =>
          bool(cols, d)
        case _ if chance(25) =>
          E.If(bool(cols, d), ofType(cols, t, d), ofType(cols, t, d))
        case _ if chance(25) =>
          E.Call("coalesce", List(ofType(cols, t, d), E.Const(const(t))), t)
        case _ if chance(15) =>
          E.Call("nullif", List(ofType(cols, t, d), E.Const(const(t))), t)
        case T.Int32 if cols.exists(c => c.name == "k") =>
          val k = pick(cols.filter(_.name == "k"))
          E.Arith(
            pick(Seq("+", "-", "*")),
            k,
            E.Const(Lit(Some(pick(Seq("1", "-1", "2", "0", "10"))), T.Int32)),
            T.Int32
          )
        case T.Dec9 if cols.exists(_.name == "p") =>
          val p = pick(cols.filter(_.name == "p"))
          E.Arith(
            pick(Seq("+", "-", "*")),
            p,
            E.Const(Lit(Some(pick(Seq("1.00", "-0.50", "0.01"))), T.Dec9)),
            T.Dec18
          )
        case T.Float64 if cols.exists(_.name == "f") =>
          val f = pick(cols.filter(_.name == "f"))
          E.Arith(pick(Seq("+", "-")), f, E.Const(Lit(Some("0.75"), T.Float64)), T.Float64)
        case T.Str =>
          val s = ofType(cols, T.Str, d)
          r.nextInt(5) match
            case 0 =>
              E.Call("upper", List(s), T.Str)
            case 1 =>
              E.Call("lower", List(s), T.Str)
            case 2 =>
              E.Call(
                "substring",
                List(
                  s,
                  E.Const(Lit(Some(pick(Seq("1", "2"))), T.Int32)),
                  E.Const(Lit(Some("1"), T.Int32))
                ),
                T.Str
              )
            case 3 =>
              E.Call("concat", List(s, E.Const(Lit(Some("x"), T.Str))), T.Str)
            case _ =>
              E.Cast(pick(cols.filter(c => c.name == "k" || c.name == "s") :+ s), T.Str)
        case T.Int64 =>
          E.Cast(ofType(cols, T.Int32, d), T.Int64)
        case _ =>
          ofType(cols, t, 0)
      end match

    end compound

    private def bool(cols: List[E.Col], depth: Int): E =
      val usable = cols.filter(comparable)
      if usable.isEmpty then
        E.IsNull(pick(cols), r.nextBoolean())
      else if depth > 0 && chance(45) then
        r.nextInt(3) match
          case 0 =>
            E.And(bool(cols, depth - 1), bool(cols, depth - 1))
          case 1 =>
            E.Or(bool(cols, depth - 1), bool(cols, depth - 1))
          case _ =>
            E.Not(bool(cols, depth - 1))
      else
        val c = pick(usable)
        val l =
          if depth > 0 && chance(20) && c.t != T.Bool then
            compound(usable, c.t, depth)
          else
            c
        r.nextInt(10) match
          case 0 =>
            E.IsNull(pick(cols), r.nextBoolean())
          case 1 =>
            E.In(
              l,
              List
                .fill(1 + r.nextInt(4))(const(c.t))
                .map(x =>
                  if KnownDifferences.inListAvoids(x) then
                    Lit(Some("0.1"), c.t)
                  else
                    x
                ),
              r.nextBoolean()
            )
          case 2 if c.t == T.Str =>
            E.Like(l, pick(Seq("%", "a%", "%b", "_", "%é%", "a_", "", "日%")), r.nextBoolean())
          case 3 if c.t != T.Bool =>
            E.Between(l, E.Const(const(c.t)), E.Const(const(c.t)))
          case 4 | 5 =>
            E.Cmp(pick(cmps), l, ofType(usable, c.t, 0))
          case _ =>
            E.Cmp(pick(cmps), l, E.Const(const(c.t)))
      end if

    end bool

    private val cmps = Seq("=", "=", "<>", "<", "<=", ">", ">=")

    def failing(): Query =
      val src  = Source.Table(pick(Seq("t1", "t2", "one")), fresh("r"))
      val cols = src.columns
      val e    = KnownDifferences.failingItems(cols, pick, chance)
      Query(src, None, Body.Select(List((fresh("c"), e)), distinct = false))

  end Builder

end QueryGenerator
