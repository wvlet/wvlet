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

  /** A query of any shape, with the NaN shapes that [[Builder]] avoids */
  val nanShaped: Gen[Query] = Gen { p =>
    NaNBuilder(p.rng).query(2)
  }

  /** A [[Builder]] that keeps the NaN shapes of [[KnownDifferences]] */
  private[generated] class NaNBuilder(r: Random) extends Builder(r):
    override protected def avoidsNaN: Boolean = false

    // Half the picks among columns take the column with NaN, and half of the double constants
    // are NaN, so that the shapes come often
    override protected def pick[A](xs: Seq[A]): A =
      val nan = xs.filter {
        case c: E.Col =>
          Query.holdsNaN(c)
        case _ =>
          false
      }
      if nan.nonEmpty && nan.size < xs.size && r.nextBoolean() then
        nan(r.nextInt(nan.size))
      else
        super.pick(xs)

    override protected def const(t: T): Lit =
      if t == T.Float64 && r.nextBoolean() then
        Lit(Some("NaN"), t)
      else
        super.const(t)

  /**
    * One select item that may fail, over one table without a filter: there, no order of evaluation
    * can decide which rows it runs on
    */
  val failing: Gen[Query] = Gen { p =>
    Builder(p.rng).failing()
  }

  /**
    * The fixed seeds 0 until 3,700 are of [[Builder]] alone: their queries stay. From there on,
    * every other seed is one of [[SharingGenerator]]
    */
  val BaseSeeds = 3700

  def isSharing(seed: Long): Boolean = seed >= BaseSeeds && seed % 2 == 0

  /** The first seeds of [[SharingGenerator]] */
  def sharingSeeds(n: Int): Seq[Long] = (0 until n).map(i => BaseSeeds + 2L * i)

  /**
    * From [[BaseSeeds]] on, one in ten of the other seeds has correlated scalar subqueries
    * ([[SharingGenerator.correlated]])
    */
  def isCorrelated(seed: Long): Boolean = seed >= BaseSeeds && seed % 20 == 1

  /** The first seeds of [[SharingGenerator.correlated]] */
  def correlatedSeeds(n: Int): Seq[Long] = (0 until n).map(i => BaseSeeds + 1 + 20L * i)

  /** Another one in ten has expressions over aggregates ([[SharingGenerator.aggregated]]) */
  def isAggregated(seed: Long): Boolean = seed >= BaseSeeds && seed % 20 == 11

  /** The first seeds of [[SharingGenerator.aggregated]] */
  def aggregatedSeeds(n: Int): Seq[Long] = (0 until n).map(i => BaseSeeds + 11 + 20L * i)

  /**
    * Another one in ten has NaN where the other seeds avoid it: MIN, MAX, and COUNT DISTINCT over
    * doubles, NaN in IN lists, and IN over a subquery of doubles ([[NaNBuilder]])
    */
  def isNaNShaped(seed: Long): Boolean = seed >= BaseSeeds && seed % 20 == 3

  /** The first seeds of [[NaNBuilder]] */
  def nanSeeds(n: Int): Seq[Long] = (0 until n).map(i => BaseSeeds + 3 + 20L * i)

  /**
    * Another one in ten adds `random()` in correlated scalar subqueries
    * ([[SharingGenerator.volatile]])
    */
  def isVolatile(seed: Long): Boolean = seed >= BaseSeeds && seed % 20 == 5

  /** The first seeds of [[SharingGenerator.volatile]] */
  def volatileSeeds(n: Int): Seq[Long] = (0 until n).map(i => BaseSeeds + 5 + 20L * i)

  /** Whether [[Builder]] alone makes the seed's query */
  def isBase(seed: Long): Boolean =
    !isSharing(seed) && !isCorrelated(seed) && !isAggregated(seed) && !isNaNShaped(seed) &&
      !isVolatile(seed)

  def fromSeed(seed: Long): Query =
    // Mix the seed, since the first draws of neighboring Random seeds are close
    val rng = Random(scala.util.hashing.byteswap64(seed))
    val gen =
      if isSharing(seed) then
        SharingGenerator.query
      else if isCorrelated(seed) then
        SharingGenerator.correlated
      else if isAggregated(seed) then
        SharingGenerator.aggregated
      else if isNaNShaped(seed) then
        nanShaped
      else if isVolatile(seed) then
        SharingGenerator.volatile
      else if rng.nextInt(8) == 0 then
        failing
      else
        query
    gen(Params(rng, 8))

  private[generated] class Builder(protected val r: Random):
    protected var names                         = 0
    protected def fresh(prefix: String): String =
      names += 1
      s"${prefix}${names}"

    protected def pick[A](xs: Seq[A]): A = xs(r.nextInt(xs.size))

    // The fixed seeds avoid these, so that their queries stay (KnownDifferences)
    protected def avoidsNaN: Boolean               = true
    protected def avoidsMinMax(c: E.Col): Boolean  = avoidsNaN && KnownDifferences.minMaxAvoids(c)
    protected def avoidsInQuery(c: E.Col): Boolean = avoidsNaN && KnownDifferences.inQueryAvoids(c)
    protected def avoidsInList(l: Lit): Boolean    = avoidsNaN && KnownDifferences.inListAvoids(l)
    protected def avoidsCountDistinct(c: E.Col): Boolean =
      avoidsNaN && KnownDifferences.countDistinctAvoids(c)

    protected def chance(percent: Int) = r.nextInt(100) < percent
    protected def comparable(c: E.Col) = c.use == Use.Any

    protected val tableChoices = Seq.fill(10)("t1") ++ Seq.fill(7)("t2") ++ Seq("one", "none")

    def query(depth: Int): Query =
      if depth > 0 && chance(18) then
        ordered(setOp(depth, List.fill(1 + r.nextInt(2))(pick(setTypes)), 1 + r.nextInt(3)))
      else
        block(depth)

    protected val setTypes = List(
      T.Int32,
      T.Int32,
      T.Int64,
      T.Dec9,
      T.Dec38,
      T.Str,
      T.Str,
      T.Date,
      T.Timestamp,
      T.Bool
    )

    /** A tree of `n` set operations over selects of these types */
    protected def setOp(depth: Int, types: List[T], n: Int): Query =
      if n == 0 then
        val src = Source.Table(pick(tableChoices), fresh("r"))
        val q   = Query(
          src,
          Option.when(chance(30))(bool(src.columns, 1)),
          Body.Select(
            types.map { t =>
              val e = ofType(src.columns, t, 1)
              fresh("c") -> (
                if e.t == t then
                  e
                else
                  ofType(src.columns, t, 0)
              )
            },
            distinct = false
          )
        )
        if chance(15) then
          ordered(q)
        else
          q
      else
        val left = r.nextInt(n)
        Query(
          Source.Empty,
          None,
          Body.SetOp(
            pick(Seq("union", "union", "intersect", "except")),
            chance(50),
            setOp(depth, types, left),
            setOp(depth, types, n - 1 - left)
          )
        )

    protected def block(depth: Int): Query =
      val src   = source(depth)
      val cols  = src.columns
      val cond  = Option.when(chance(45))(bool(cols, 2))
      val sub   = Option.when(depth > 0 && chance(22))(subquery(cols, depth - 1))
      val where = (cond ++ sub).reduceOption(E.And(_, _))
      val body  =
        if chance(45) then
          aggregate(cols)
        else
          select(cols, src)
      ordered(Query(src, where, body))

    /** With an ORDER BY, and a LIMIT when the order is of every column */
    protected def ordered(q: Query): Query =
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

    protected def leaf(depth: Int): Source =
      if depth > 0 && chance(30) then
        Source.Derived(query(depth - 1), fresh("q"))
      else
        val t = pick(tableChoices)
        Source.Table(t, fresh("r"))

    protected def source(depth: Int): Source =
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

    protected def join(l: Source, rt: Source): Source =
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

    protected def select(cols: List[E.Col], src: Source): Body =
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
      val windows =
        if chance(25) then
          val w = window(cols, src)
          val e = w.map(x => fresh("w") -> x)
          e ++ (
            if chance(60) then
              w.flatMap(nearMiss).map(x => fresh("w") -> x)
            else
              None
          )
        else
          Nil
      // An expression next to a copy with one thing changed
      val pairs =
        if chance(45) then
          items.flatMap((_, e) => nearMiss(e)).take(2).map(e => fresh("c") -> e)
        else
          Nil
      val all = items ++ pairs ++ windows
      Body.Select(
        all,
        distinct && all.forall((_, e) => !isWindow(e)) &&
          all.forall((_, e) => Query.useOf(e) == Use.Any)
      )

    end select

    protected def isWindow(e: E): Boolean =
      e match
        case E.Window(_, _, _, _, _, _, _) =>
          true
        case _ =>
          false

    /** The expression with one thing changed, if it has something to change */
    protected def nearMiss(e: E): Option[E] =
      val changed =
        e match
          case E.Const(Lit(Some(v), t)) =>
            List(E.Const(Lit(Some(pick(EdgeTables.valuesOf(t)).get), t)))
          case E.Cmp("=", l, rt) =>
            List(E.Cmp("<>", l, rt))
          case E.Cmp(op, l, rt) =>
            List(E.Cmp("=", l, rt), E.Cmp(pick(cmps), l, rt))
          case E.IsNull(x, n) =>
            List(E.IsNull(x, !n))
          case E.In(x, vs, n) =>
            List(
              E.In(x, vs, !n),
              E.In(x, List(const(x.t)).filterNot(avoidsInList) ++ vs.drop(1), n)
            )
          case E.Like(x, p, n) =>
            List(E.Like(x, p, !n), E.Like(x, pick(patterns), n))
          case E.And(l, rt) =>
            List(E.Or(l, rt))
          case E.Or(l, rt) =>
            List(E.And(l, rt))
          case E.Arith(op, l, rt, t) if op != "/" =>
            List(
              E.Arith(
                pick(
                  if t == T.Float64 then
                    Seq("+", "-")
                  else
                    Seq("+", "-", "*")
                ),
                l,
                rt,
                t
              )
            )
          case E.Cast(x, to) =>
            List(E.TryCast(x, to))
          case E.Window(f, args, p, order, frame, t, _) =>
            val flips =
              order.map(k => k.copy(nullsFirst = !k.nullsFirst)) match
                case k :: rest =>
                  List(
                    E.Window(f, args, p, k :: rest, frame, t),
                    E.Window(
                      f,
                      args,
                      p,
                      order.updated(0, order.head.copy(desc = !order.head.desc)),
                      frame,
                      t
                    )
                  )
                case Nil =>
                  Nil
            val others =
              f match
                case "rank" =>
                  List(E.Window("dense_rank", args, p, order, frame, t))
                case "lag" =>
                  List(E.Window("lead", args, p, order, frame, t))
                case "min" =>
                  List(E.Window("max", args, p, order, frame, t))
                case _ =>
                  Nil
            val frames =
              frame match
                case Frame.Rows(a, b) =>
                  List(
                    E.Window(f, args, p, order, Frame.Rows(a.map(_ - 1), b), t),
                    E.Window(f, args, p, order, Frame.Rows(a, None), t)
                  )
                case _ =>
                  Nil
            val parts =
              if p.nonEmpty then
                List(E.Window(f, args, p.drop(1), order, frame, t))
              else
                Nil
            flips ++ others ++ frames ++ parts
          case _ =>
            Nil
      // Constants that choose what a function does stay in its domain
      val arguments =
        e match
          case E.Call(f, args, t) if functionArguments.contains(f) =>
            val i = args.size - 1
            List(
              E.Call(
                f,
                args.updated(i, E.Const(Lit(Some(pick(functionArguments(f))), args(i).t))),
                t
              )
            )
          case E.Call(f, args, t) =>
            args
              .zipWithIndex
              .flatMap((a, i) => nearMiss(a).map(x => E.Call(f, args.updated(i, x), t)))
          case _ =>
            Nil
      val candidates = (changed ++ arguments).filter {
        case E.In(_, Nil, _) =>
          false
        case x =>
          x != e
      }
      Option.when(candidates.nonEmpty)(pick(candidates))

    end nearMiss

    /** The values of the last argument, a constant, of functions that take one */
    protected val functionArguments = Map(
      "substring"      -> Seq("1", "2", "3"),
      "repeat"         -> Seq("0", "1", "2"),
      "round"          -> Seq("0", "1"),
      "regexp_matches" -> Seq("a", "A", "^a", "b$", ".", "^$"),
      "regexp_extract" -> Seq("a", "[a-z]+", "^.", "[0-9]+"),
      "starts_with"    -> Seq("a", "A", "", "i"),
      "contains"       -> Seq("a", "b", "", "%")
    )

    protected def call(f: String, x: E, lt: T, t: T): E = E.Call(
      f,
      List(x, E.Const(Lit(Some(pick(functionArguments(f))), lt))),
      t
    )

    protected def stringFunction(s: E): E =
      pick(Seq("repeat", "regexp_extract")) match
        case f @ "regexp_extract" =>
          call(f, s, T.Str, T.Str)
        case f =>
          call(f, s, T.Int32, T.Str)

    protected def tables(s: Source): Option[List[String]] =
      s match
        case Source.Table(_, a) =>
          Some(List(a))
        case Source.Join(JoinType.Inner | JoinType.Cross, l, rt, _) =>
          for
            a <- tables(l)
            b <- tables(rt)
          yield a ++ b
        case _ =>
          None

    protected def window(cols: List[E.Col], src: Source): Option[E] =
      val usable = cols.filter(comparable)
      // Without outer joins, the row numbers of the tables make an order total
      val ids = tables(src).map(_.flatMap(a => cols.filter(c => c.rel == a && c.name == "id")))
      def key(e: E) = WindowKey(e, r.nextBoolean(), r.nextBoolean())
      if usable.isEmpty then
        None
      else
        val partition         = List.fill(r.nextInt(2))(pick(usable): E)
        val order             = List.fill(1 + r.nextInt(2))(key(pick(usable)))
        val total             = ids.map(is => order ++ is.map(i => key(i)))
        val numbers           = usable.filter(c => Set("k", "i", "p", "m").contains(c.name))
        def sumType(c: E.Col) =
          if c.t == T.Dec9 then
            T.SumDec9
          else if c.t == T.Dec18 then
            T.SumDec18
          else
            T.Int64
        val (frame, keys) =
          total match
            case Some(o) if chance(50) =>
              (
                Frame.Rows(
                  pick(Seq(None, Some(-2), Some(-1), Some(0))),
                  pick(Seq(None, Some(0), Some(1)))
                ),
                o
              )
            case _ =>
              (
                Frame.Default,
                if chance(20) then
                  Nil
                else
                  order
              )
        r.nextInt(6) match
          case 0 =>
            Some(
              E.Window(
                pick(Seq("rank", "dense_rank")),
                Nil,
                partition,
                order,
                Frame.Default,
                T.Int64
              )
            )
          case 1 if total.isDefined =>
            Some(E.Window("row_number", Nil, partition, total.get, Frame.Default, T.Int64))
          case 2 if total.isDefined =>
            val c = pick(usable)
            Some(
              E.Window(
                pick(Seq("lag", "lead")),
                if chance(50) then
                  List(c)
                else
                  List(c, E.Const(Lit(Some(pick(Seq("0", "1", "2"))), T.Int32)))
                ,
                partition,
                total.get,
                Frame.Default,
                c.t
              )
            )
          case 3 if numbers.nonEmpty =>
            val c = pick(numbers)
            Some(E.Window("sum", List(c), partition, keys, frame, sumType(c)))
          case 4 if usable.exists(c => !avoidsMinMax(c)) =>
            val c = pick(usable.filterNot(avoidsMinMax))
            Some(E.Window(pick(Seq("min", "max")), List(c), partition, keys, frame, c.t))
          case _ =>
            Some(
              E.Window(
                "count",
                if chance(50) then
                  Nil
                else
                  List(pick(usable))
                ,
                partition,
                keys,
                frame,
                T.Int64
              )
            )
        end match
      end if

    end window

    /** A condition with a subquery, often correlated */
    protected def subquery(cols: List[E.Col], depth: Int): E =
      val usable                 = cols.filter(comparable)
      val inner                  = Source.Table(pick(tableChoices), fresh("s"))
      val ics                    = inner.columns
      val few                    = Set("k", "f", "p", "s", "b")
      def correlation: Option[E] =
        val pairs =
          for
            a <- usable
            b <- ics
            if a.t == b.t && comparable(b) && (few(b.name) || chance(20))
          yield (a, b)
        Option.when(pairs.nonEmpty && chance(60)) {
          val (a, b) = pick(pairs)
          E.Cmp(
            if chance(75) then
              "="
            else
              pick(cmps)
            ,
            b,
            a
          )
        }
      val own          = Option.when(chance(40))(bool(ics, 1))
      val where        = (correlation ++ own).reduceOption(E.And(_, _))
      def column(t: T) = ics.filter(c => c.t == t && comparable(c))
      val c            =
        if usable.isEmpty then
          None
        else
          Some(pick(usable))
      (r.nextInt(4), c) match
        case (0 | 1, Some(x)) if column(x.t).nonEmpty && !avoidsInQuery(x) =>
          val q = Query(
            inner,
            where,
            Body.Select(List(fresh("c") -> pick(column(x.t))), distinct = chance(20))
          )
          E.InQuery(x, q, r.nextBoolean())
        case (2, Some(x)) if column(x.t).exists(y => !avoidsMinMax(y)) =>
          val y = pick(column(x.t).filterNot(avoidsMinMax))
          val f = pick(Seq("min", "max"))
          val q = Query(
            inner,
            where,
            Body.Aggregate(Nil, List(fresh(f) -> Agg(f, Some(y), distinct = false, y.t)), None)
          )
          E.Cmp(pick(cmps), x, E.Scalar(q, y.t))
        case (3, Some(x)) if x.t == T.Int64 =>
          val q = Query(
            inner,
            where,
            Body.Aggregate(
              Nil,
              List(fresh("n") -> Agg("count", None, distinct = false, T.Int64)),
              None
            )
          )
          E.Cmp(pick(cmps), x, E.Scalar(q, T.Int64))
        case _ =>
          E.Exists(
            Query(inner, where, Body.Select(List(fresh("c") -> ics.head), distinct = false)),
            r.nextBoolean()
          )
      end match

    end subquery

    /** A quotient by a constant other than zero */
    protected def divided(cols: List[E.Col]): Option[E] = Option
      .when(cols.exists(_.name == "k"))(pick(cols.filter(_.name == "k")))
      .map(k => E.Arith("/", k, E.Const(Lit(Some(pick(Seq("2", "-3", "7"))), T.Int32)), T.Float64))

    protected def aggregate(cols: List[E.Col]): Body =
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

    protected def agg(cols: List[E.Col]): (String, Agg) =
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
            Agg("count", Some(e), d && comparable(e) && !avoidsCountDistinct(e), T.Int64)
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
          val ok = usable.filterNot(c => avoidsMinMax(c))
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
    protected def const(t: T): Lit =
      if chance(5) then
        Lit(None, t)
      else
        Lit(pick(EdgeTables.valuesOf(t)), t)

    protected def ofType(cols: List[E.Col], t: T, depth: Int): E =
      val cs = cols.filter(c => c.t == t && comparable(c))
      if cs.nonEmpty && (depth == 0 || chance(60)) then
        pick(cs)
      else if depth > 0 && cs.nonEmpty then
        compound(cols, t, depth)
      else
        E.Const(const(t))

    protected def value(cols: List[E.Col], depth: Int): E =
      val t = pick(cols).t
      if t == T.Bool && depth > 0 then
        bool(cols, depth)
      else if depth > 0 && chance(40) then
        compound(cols, t, depth)
      else
        pick(cols.filter(_.t == t))

    protected def compound(cols: List[E.Col], t: T, depth: Int): E =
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
          r.nextInt(8) match
            case 5 | 6 | 7 =>
              stringFunction(s)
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

    protected def bool(cols: List[E.Col], depth: Int): E =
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
        r.nextInt(11) match
          case 10 if c.t == T.Str =>
            E.Like(l, pick(patterns), r.nextBoolean())
          case 0 =>
            E.IsNull(pick(cols), r.nextBoolean())
          case 1 =>
            E.In(
              l,
              List
                .fill(1 + r.nextInt(4))(const(c.t))
                .map(x =>
                  if avoidsInList(x) then
                    Lit(Some("0.1"), c.t)
                  else
                    x
                ),
              r.nextBoolean()
            )
          case 2 | 3 if c.t == T.Str && depth > 0 && chance(50) =>
            call(pick(Seq("regexp_matches", "starts_with", "contains")), l, T.Str, T.Bool)
          case 2 if c.t == T.Str =>
            E.Like(l, pick(patterns), r.nextBoolean())
          case 3 if c.t != T.Bool =>
            E.Between(l, E.Const(const(c.t)), E.Const(const(c.t)))
          case 4 | 5 =>
            E.Cmp(pick(cmps), l, ofType(usable, c.t, 0))
          case _ =>
            E.Cmp(pick(cmps), l, E.Const(const(c.t)))
      end if

    end bool

    protected val patterns = Seq("%", "a%", "%b", "_", "%é%", "a_", "", "日%")

    protected val cmps = Seq("=", "=", "<>", "<", "<=", ">", ">=", ">=")

    /** An expression that fails for some rows on both engines, or on none */
    private def failingItem(cols: List[E.Col]): E =
      val l                 = cols.find(_.name == "l").get
      def lit(v: String): E = E.Const(Lit(Some(v), T.Int64))
      val sums              =
        for
          op <- Seq("+", "-", "*")
          v  <- Seq("0", "1", "-1", "2")
        yield E.Arith(op, l, lit(v), T.Int64): E
      val casts = Seq[E](
        E.Cast(l, T.Int32),
        E.Cast(cols.find(_.name == "i").get, T.Int64),
        E.Cast(l, T.Float64),
        E.Cast(cols.find(_.name == "s").get, T.Int32),
        E.Cast(cols.find(_.name == "k").get, T.Bool),
        E.Cast(cols.find(_.name == "t").get, T.Timestamp),
        E.Cast(cols.find(_.name == "u").get, T.Date),
        E.Cast(cols.find(_.name == "l").get, T.Str),
        E.Cast(cols.find(_.name == "t").get, T.Str),
        E.Cast(cols.find(_.name == "u").get, T.Str),
        E.Cast(cols.find(_.name == "b").get, T.Str),
        E.Cast(cols.find(_.name == "b").get, T.Int32),
        E.Cast(cols.find(_.name == "m").get, T.Int64),
        E.Cast(cols.find(_.name == "p").get, T.Int32),
        E.Cast(cols.find(_.name == "f").get, T.Int32)
      )
      if chance(40) then
        pick(sums)
      else
        pick(casts)

    end failingItem

    def failing(): Query =
      val src  = Source.Table(pick(Seq("t1", "t2", "one")), fresh("r"))
      val cols = src.columns
      val e    = failingItem(cols)
      // The twin of a cast gives NULL where the cast fails
      val twin =
        e match
          case E.Cast(x, to) if chance(25) =>
            List(fresh("c") -> E.TryCast(x, to))
          case _ =>
            Nil
      Query(src, None, Body.Select((fresh("c") -> e) :: twin, distinct = false))

  end Builder

end QueryGenerator
