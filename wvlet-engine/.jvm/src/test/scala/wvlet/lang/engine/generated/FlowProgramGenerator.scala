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

import scala.util.Random

/**
  * Generates programs of the forms that only flow has: models, vals, functions, fragments, methods,
  * and operators in any order. The few names are used again and again, for columns, vals,
  * parameters, and aliases, so that a name often has a near miss that means something else
  */
object FlowProgramGenerator:
  def fromSeed(seed: Long): FlowProgram = programs(seed).next()

  /** The programs of a seed, for a caller that looks for one that returns rows */
  def programs(seed: Long): Iterator[FlowProgram] =
    val r = Random(scala.util.hashing.byteswap64(seed ^ 0x666c6f77L))
    Iterator.continually(FlowProgram(Builder(Random(r.nextLong())).program()))

  // Names of the tables' columns (id, k, i, n, s, ...) are among those of new columns
  private val columnNames = List("k", "n", "s", "i", "x", "y", "v", "w", "total")
  // A column with the name of a val or a model's parameter is an error, so these are no columns
  private val valNames   = List("lo", "cfg", "a", "g", "q")
  private val paramNames = List("lo", "cfg", "arg", "hi")
  // Of a function, whose body reads no column. An argument may read a column of the same name
  private val functionParams = List("s", "k", "x", "lo", "arg", "v")
  private val aliases        = List("a", "b", "x", "cfg", "q", "w")

  /** A column, and whether its values are small enough to add and to double */
  private case class C(e: E.Col, small: Boolean):
    def name: String = e.name

  /** What an expression can read */
  private case class Env(
      cols: List[C],
      params: List[(String, E, Boolean)] = Nil,
      functions: Boolean = true
  )

  private case class Fn(name: String, params: List[(String, T)], ret: Option[T], body: E)
  private case class Model(
      name: String,
      params: List[(String, T)],
      body: FlowPipe,
      cols: List[C],
      unique: Option[String]
  )

  /** The rows below some operators */
  private case class Rows(cols: List[C], unique: Option[String], alias: Option[String])

  /**
    * The parameters of a definition's body changed by `f`, given their name and value. Within the
    * body of another definition, the parameters are its own, and only their values are of this one
    */
  def mapParams(e: E, level: Int = 0)(f: (String, E) => E): E =
    e match
      case E.Named(Form.Param(n), v) =>
        if level == 0 then
          f(n, v)
        else
          E.Named(Form.Param(n), mapParams(v, level - 1)(f))
      case E.Named(Form.Function(n, ps, as, ret), body) =>
        E.Named(
          Form.Function(n, ps, as.map(mapParams(_, level)(f)), ret),
          mapParams(body, level + 1)(f)
        )
      case E.Named(Form.Subquery(p), v) =>
        val x = v.withChildren(v.children.map(mapParams(_, level)(f)))
        subquery(p.mapExprs((e, l) => mapParams(e, level + l)(f)), x)
      case other =>
        other.withChildren(other.children.map(mapParams(_, level)(f)))

  /** The expression of a definition's body when the definition is used with these arguments */
  def bind(e: E, args: Map[String, E], level: Int = 0): E =
    mapParams(e, level)((n, v) => E.Named(Form.Param(n), args.getOrElse(n, v)))

  /** The expression with the subquery of this pipe */
  def subquery(p: FlowPipe, like: E): E = E.Named(
    Form.Subquery(p),
    like match
      case E.InQuery(x, _, n) =>
        E.InQuery(x, p.meaning, n)
      case E.Exists(_, n) =>
        E.Exists(p.meaning, n)
      case E.Scalar(_, t) =>
        E.Scalar(p.meaning, t)
      case other =>
        throw IllegalArgumentException(s"Not a subquery: ${other}")
  )

  private class Builder(r: Random):
    private def pick[A](xs: Seq[A]): A        = xs(r.nextInt(xs.size))
    private def chance(percent: Int): Boolean = r.nextInt(100) < percent
    private def int(n: Int): E                = E.Const(Lit(Some(n.toString), T.Int32))
    private def str(s: String): E             = E.Const(Lit(Some(s), T.Str))
    private var count                         = 0
    private def fresh(prefix: String): String =
      count += 1
      s"${prefix}${count}"

    private var vals: List[(String, E, Boolean)] = Nil
    private var functions: List[Fn]              = Nil
    private var models: List[Model]              = Nil

    def program(): FlowPipe =
      r.shuffle(valNames).take(r.nextInt(4)).foreach(n => vals = vals :+ newVal(n))
      (0 until r.nextInt(3)).foreach(_ => functions = functions :+ newFunction())
      (0 until r.nextInt(3)).foreach(_ => models = models :+ newModel())
      val (p, rows) = pipe(1 + r.nextInt(5), Nil, main = true)
      ordered(p, rows)

    private def newVal(name: String): (String, E, Boolean) =
      r.nextInt(6) match
        case 0 | 1 =>
          (name, int(r.nextInt(9) - 2), true)
        case 2 =>
          (name, small(Env(Nil, functions = false), 2), true)
        case 3 =>
          (name, str(pick(texts)), false)
        case 4 =>
          (name, constant(pick(Seq(T.Date, T.Dec9, T.Bool))), false)
        case _ =>
          (name, call(E.Call("upper", List(str("ab")), T.Str), "upper"), false)

    private val texts = List("a", "A", "ab", "b", "é", "")

    private def constant(t: T): E =
      t match
        case T.Int32 =>
          int(r.nextInt(9) - 2)
        case T.Str =>
          str(pick(texts))
        case _ =>
          E.Const(Lit(pick(EdgeTables.valuesOf(t).filterNot(_.contains("NaN"))), t))

    private val paramTypes = Seq(T.Int32, T.Int32, T.Int32, T.Str, T.Str, T.Date, T.Float64)

    private def newParams(names: List[String], n: Int): List[(String, T)] = r
      .shuffle(names)
      .take(n)
      .map(_ -> pick(paramTypes))

    private def placeholders(ps: List[(String, T)]): List[(String, E, Boolean)] = ps.map((n, t) =>
      (n, constant(t), t == T.Int32)
    )

    private def newFunction(): Fn =
      val ps   = newParams(functionParams, 1 + r.nextInt(2))
      val env  = Env(Nil, placeholders(ps))
      val t    = pick(Seq(T.Int32, T.Int32, T.Str, T.Bool))
      val body = expr(env, t, 2)
      val ret  =
        if chance(50) then
          None
        else if t == T.Int32 && chance(40) then
          Some(pick(Seq(T.Int64, T.Str)))
        else
          Some(t)
      Fn(fresh("f"), ps, ret, body)

    /** Small integers stay small */
    private def callOf(f: Fn, env: Env, depth: Int): E =
      val args = f.params.map((_, t) => argument(env, t, depth))
      val body = bind(f.body, f.params.map(_._1).zip(args).toMap)
      E.Named(
        Form.Function(f.name, f.params, args, f.ret),
        f.ret.map(E.Cast(body, _)).getOrElse(body)
      )

    private def argument(env: Env, t: T, depth: Int): E =
      if t == T.Int32 then
        small(env, depth)
      else
        expr(env, t, depth)

    private def newModel(): Model =
      val ps        = newParams(paramNames, r.nextInt(3))
      val reserved  = ps.map(_._1).toSet
      val (p, rows) = pipe(1 + r.nextInt(3), placeholders(ps), main = false, reserved = reserved)
      Model(fresh("m"), ps, p, rows.cols, rows.unique)

    private def read(m: Model, env: Env): FlowSource =
      val args = m.params.map((_, t) => argument(env, t, 1))
      val b    = m.params.map(_._1).zip(args).toMap
      FlowSource.Model(
        m.name,
        m.params,
        args,
        m.params.size > 1 && chance(40) || m.params.nonEmpty && chance(20),
        m.body.mapExprs((e, l) => bind(e, b, l))
      )

    private val tables = Seq(
      "t1",
      "t1",
      "t1",
      "t1",
      "t1",
      "t1",
      "t2",
      "t2",
      "t2",
      "t2",
      "one",
      "none"
    )

    private def tableRows(alias: Option[String]): Rows = Rows(
      EdgeTables
        .columns
        .map(c => C(new E.Col("", c.name, c.t, c.use), c.name == "k" || c.name == "id")),
      Some("id"),
      alias
    )

    private def source(params: List[(String, E, Boolean)], main: Boolean): (FlowSource, Rows) =
      // An argument may be a val or a parameter of this body, not a column
      val env = Env(Nil, params)
      r.nextInt(10) match
        case 0 | 1 | 2 | 3 | 4 if models.nonEmpty =>
          val m = pick(models)
          (read(m, env), Rows(m.cols, m.unique, None))
        case 5 =>
          val (p, rows) = pipe(1 + r.nextInt(2), params, main = false)
          (
            if main && params.isEmpty then
              FlowSource.With(fresh("c"), p)
            else
              FlowSource.Braces(p)
            ,
            rows.copy(alias = None)
          )
        case _ =>
          (FlowSource.Table(pick(tables)), tableRows(None))

    /** `n` operators over a source. `reserved` names no column */
    private def pipe(
        n: Int,
        params: List[(String, E, Boolean)],
        main: Boolean,
        reserved: Set[String] = Set.empty
    ): (FlowPipe, Rows) =
      val (src, rows0) = source(params, main)
      val alias        = Option.when(chance(60))(pick(aliases))
      var rows         = rows0.copy(alias = alias)
      val ops          = List.newBuilder[FlowOp]
      val avoid        = reserved ++ params.map(_._1)
      (0 until n).foreach { _ =>
        val (o, next) = operator(rows, params, avoid)
        ops ++= o
        rows = next
      }
      (FlowPipe(src, alias, ops.result()), rows)

    private def names(rows: Rows, avoid: Set[String], n: Int): List[String] =
      val free = columnNames.filterNot(c => avoid(c) || rows.cols.exists(_.name == c))
      val more = List.fill(n)(fresh("c"))
      (r.shuffle(free) ++ more).take(n)

    private def envOf(rows: Rows, params: List[(String, E, Boolean)]): Env = Env(
      rows
        .cols
        .map(c =>
          if rows.alias.nonEmpty && chance(25) then
            c.copy(e = new E.Col(rows.alias.get, c.e.name, c.e.t, c.e.use))
          else
            c
        ),
      params
    )

    private def operator(
        rows: Rows,
        params: List[(String, E, Boolean)],
        avoid: Set[String]
    ): (List[FlowOp], Rows) =
      val env     = envOf(rows, params)
      val out     = rows.copy(alias = None)
      val clean   = rows.cols.forall(_.e.use == Use.Any)
      val limited = rows.cols.size <= 6 && clean
      r.nextInt(20) match
        case 0 | 1 =>
          (List(FlowOp.Where(bool(env, 2))), rows)
        case 2 =>
          fragment(rows, avoid)
        case 3 | 4 if rows.alias.nonEmpty || chance(30) =>
          (List(FlowOp.Where(withSubquery(rows, env, params))), rows)
        case 5 | 6 | 7 =>
          select(rows, env, avoid)
        case 8 | 9 =>
          val n          = names(rows, avoid, 1).head
          val (e, small) = value(env, rows)
          (
            List(FlowOp.Add(Item(n, e, style), chance(25))),
            out.copy(cols = rows.cols :+ C(column(n, e), small))
          )
        case 10 if rows.cols.size > 2 =>
          val drop = r.shuffle(rows.cols.map(_.name)).take(1 + r.nextInt(rows.cols.size / 2))
          (
            List(FlowOp.Exclude(drop)),
            out.copy(
              cols = rows.cols.filterNot(c => drop.contains(c.name)),
              unique = rows.unique.filterNot(drop.contains)
            )
          )
        case 11 =>
          val from = pick(rows.cols).name
          val to   = names(rows, avoid, 1).head
          (
            List(FlowOp.Rename(from, to)),
            out.copy(
              cols = rows
                .cols
                .map(c =>
                  if c.name == from then
                    C(new E.Col("", to, c.e.t, c.e.use), c.small)
                  else
                    c
                ),
              unique = rows
                .unique
                .map(u =>
                  if u == from then
                    to
                  else
                    u
                )
            )
          )
        case 12 if rows.cols.size > 1 =>
          val moved = r.shuffle(rows.cols.map(_.name)).take(1 + r.nextInt(2))
          (List(FlowOp.Shift(moved, chance(30))), out)
        case 13 if clean =>
          (List(FlowOp.Dedup), out)
        case 14 | 15 =>
          group(rows, env, avoid)
        case 16 if limited =>
          (List(FlowOp.Sort(sortKeys(rows), Some(limit(env)))), out)
        case 17 | 18 =>
          join(rows, params, avoid)
        case 19 if limited =>
          setOperation(rows, params)
        case _ =>
          fragment(rows, avoid)
      end match

    end operator

    private def style: ItemStyle =
      if chance(30) then
        ItemStyle.Equals
      else
        ItemStyle.As

    private def column(name: String, e: E): E.Col = new E.Col("", name, e.t, Query.useOf(e))

    /** An expression of any type, and whether it is small */
    private def value(env: Env, rows: Rows): (E, Boolean) =
      r.nextInt(8) match
        case 0 | 1 | 2 =>
          (small(env, 2), true)
        case 3 if rows.unique.nonEmpty && rows.cols.exists(_.e.use == Use.Any) =>
          val by  = pick(env.cols.filter(_.e.use == Use.Any)).e
          val u   = env.cols.find(_.name == rows.unique.get).get.e
          val key = WindowKey(u, r.nextBoolean(), r.nextBoolean())
          (E.Window("row_number", Nil, List(by), List(key), Frame.Default, T.Int64), false)
        case _ =>
          (expr(env, pick(Seq(T.Str, T.Str, T.Bool, T.Int32, T.Date, T.Dec9, T.Float64)), 2), false)

    private def select(rows: Rows, env: Env, avoid: Set[String]): (List[FlowOp], Rows) =
      val n = 1 + r.nextInt(4)
      // Names of the input too: `k + 1 as k`, and `k as n, n as k`
      val fresh = r.shuffle(columnNames.filterNot(avoid)).take(n)
      val items = fresh.map { name =>
        if chance(35) then
          val c = pick(env.cols)
          (Item(name, c.e, style), c.small)
        else
          val (e, s) = value(env, rows)
          (Item(name, e, style), s)
      }
      val bare = env
        .cols
        .filter(c => c.e.rel == "" && !fresh.contains(c.name))
        .filter(_ => chance(20))
        .take(3)
        .map(c => (Item(c.name, c.e, ItemStyle.Bare), c.small))
      val all      = r.shuffle(items ++ bare)
      val cols     = all.map((i, s) => C(column(i.name, i.e), s))
      val distinct = chance(15) && cols.forall(_.e.use == Use.Any)
      val unique   = all.collectFirst {
        case (Item(n, c: E.Col, _), _) if rows.unique.contains(c.name) =>
          n
      }
      (List(FlowOp.Select(all.map(_._1), distinct)), Rows(cols, unique, None))

    private def group(rows: Rows, env: Env, avoid: Set[String]): (List[FlowOp], Rows) =
      val usable = env.cols.filter(_.e.use == Use.Any)
      val n      = 1 + r.nextInt(3)
      val picked = r.shuffle(columnNames.filterNot(avoid)).take(n + 1)
      val keys   =
        if usable.isEmpty || chance(20) then
          Nil
        else if chance(50) then
          val c = pick(usable)
          if c.e.rel == "" then
            List((Item(c.name, c.e, ItemStyle.Bare), c.small))
          else
            List((Item(picked.last, c.e, style), c.small))
        else
          val (e, s) = value(env.copy(cols = usable), rows.copy(unique = None))
          List((Item(picked.last, e, style), s))
      val taken = keys.map(_._1.name).toSet
      val aggs  =
        picked
          .take(n)
          .filterNot(taken)
          .map(name => (AggItem(name, aggregate(env), style), false)) match
          case Nil =>
            List((AggItem(fresh("c"), Agg("count", None, false, T.Int64), ItemStyle.As), false))
          case as =>
            as
      val cols =
        keys.map((i, s) => C(column(i.name, i.e), s)) ++
          aggs.map((a, _) =>
            C(
              new E.Col(
                "",
                a.name,
                a.agg.t,
                if a.agg.fn == "avg" then
                  Use.Approximate
                else
                  Use.Any
              ),
              false
            )
          )
      // Filters of groups are what SQL has HAVING for
      val out    = Rows(cols, keys.headOption.map(_._1.name), None)
      val having =
        Option.when(chance(45) && cols.exists(_.e.use == Use.Any))(
          FlowOp.Where(bool(Env(cols, env.params), 1))
        )
      (FlowOp.Group(keys.map(_._1), aggs.map(_._1)) :: having.toList, out)

    end group

    private def aggregate(env: Env): Agg =
      val usable = env.cols.filter(_.e.use == Use.Any)
      r.nextInt(7) match
        case 0 =>
          Agg("count", None, distinct = false, T.Int64)
        case 1 | 2 =>
          Agg("sum", Some(small(env, 2)), distinct = false, T.Int64)
        case 3 if usable.nonEmpty =>
          val e =
            if chance(50) then
              pick(usable).e
            else
              value(env.copy(cols = usable), Rows(Nil, None, None))._1
          Agg(pick(Seq("min", "max")), Some(e), distinct = false, e.t) match
            case a if e.t == T.Bool =>
              a.copy(fn = "count", t = T.Int64)
            case a =>
              a
        case 4 if usable.nonEmpty =>
          Agg("count", Some(pick(usable).e), distinct = chance(60), T.Int64)
        case 5 =>
          Agg("count", None, distinct = false, T.Int64, Some(bool(env, 1)))
        case _ =>
          Agg("avg", Some(small(env, 1)), distinct = false, T.Float64)

    private def sortKeys(rows: Rows): List[SortKey] = r
      .shuffle(rows.cols)
      .map(c => SortKey(c.name, r.nextBoolean(), r.nextBoolean()))

    private def limit(env: Env): E =
      // Not a parameter: the argument of a call may be negative
      val named = names(env, T.Int32).filter {
        case E.Named(Form.Val(_), _) =>
          true
        case _ =>
          false
      }
      val counts = named.filter(e =>
        FlowPipe.valueOf(e) match
          case E.Const(Lit(Some(v), _)) =>
            v.toInt >= 0
          case _ =>
            false
      )
      if counts.nonEmpty && chance(60) then
        pick(counts)
      else
        int(
          if chance(8) then
            0
          else
            2 + r.nextInt(6)
        )

    private def setOperation(rows: Rows, params: List[(String, E, Boolean)]): (List[FlowOp], Rows) =
      val table = tableRows(None)
      val env   = envOf(table, params)
      // By position: the columns of the right side have other names
      val names = r.shuffle(columnNames.filterNot(params.map(_._1).toSet)).take(rows.cols.size)
      val items = names
        .zip(rows.cols)
        .map((n, c) =>
          Item(
            n,
            if c.small && c.e.t == T.Int32 then
              small(env, 1)
            else
              expr(env, c.e.t, 1)
            ,
            ItemStyle.As
          )
        )
      val right = FlowPipe(
        FlowSource.Table(pick(tables)),
        None,
        List(FlowOp.Where(bool(env, 1)), FlowOp.Select(items, distinct = false))
      )
      val op  = pick(Seq("union", "union", "union", "union", "intersect", "except", "except"))
      val all = chance(60)
      (List(FlowOp.SetOp(op, all, right)), rows.copy(unique = None, alias = None))

    private def join(
        rows: Rows,
        params: List[(String, E, Boolean)],
        avoid: Set[String]
    ): (List[FlowOp], Rows) =
      rows.alias match
        case None =>
          fragment(rows, avoid)
        case Some(left) =>
          val (src, right0) =
            if models.nonEmpty && chance(60) then
              val m = pick(models)
              (read(m, Env(Nil, params)), Rows(m.cols, m.unique, None))
            else
              (FlowSource.Table(pick(tables)), tableRows(None))
          val alias                        = pick(aliases.filterNot(_ == left))
          def of(rel: String, cs: List[C]) = cs.map(c =>
            C(new E.Col(rel, c.name, c.e.t, c.e.use), c.small)
          )
          val l      = of(left, rows.cols)
          val rs     = of(alias, right0.cols)
          val both   = l ++ rs
          val shared = rows
            .cols
            .filter(c =>
              c.e.use == Use.Any &&
                right0.cols.exists(d => d.name == c.name && d.e.t == c.e.t && d.e.use == Use.Any)
            )
          val pairs =
            for
              x <- l
              y <- rs
              if x.e.t == y.e.t && x.e.use == Use.Any && y.e.use == Use.Any
            yield (x, y)
          val env  = Env(both, params)
          val kind = pick(
            Seq(
              JoinType.Inner,
              JoinType.Inner,
              JoinType.Left,
              JoinType.Left,
              JoinType.Right,
              JoinType.Full
            )
          )
          val on =
            if shared.nonEmpty && chance(35) then
              JoinOn.Key(pick(shared).name)
            else if pairs.nonEmpty then
              // Of few distinct values, so that rows match
              val small  = pairs.filter((x, y) => x.small && y.small)
              val (x, y) = pick(
                if small.nonEmpty && chance(70) then
                  small
                else
                  pairs
              )
              val eq =
                if r.nextBoolean() then
                  E.Cmp("=", x.e, y.e)
                else
                  E.Cmp("=", y.e, x.e)
              JoinOn.Condition(
                if chance(35) then
                  E.And(eq, bool(Env(pick(Seq(l, rs)), params), 1))
                else
                  eq
              )
            else
              JoinOn.Always
          val joinKind =
            if on == JoinOn.Always then
              JoinType.Cross
            else
              kind
          val key =
            on match
              case JoinOn.Key(k) =>
                shared.find(_.name == k).map(c => C(new E.Col("", k, c.e.t, c.e.use), c.small))
              case _ =>
                None
          val out   = r.shuffle(columnNames.filterNot(avoid)).take(1 + r.nextInt(4))
          val items = out
            .zipWithIndex
            .map { (name, i) =>
              val c =
                if i == 0 && key.nonEmpty then
                  key.get
                else
                  pick(both)
              if c.small && chance(30) then
                (Item(name, small(env.copy(cols = List(c)), 1), style), true)
              else
                (Item(name, c.e, style), c.small)
            }
          val filter = Option.when(chance(35))(bool(env, 1))
          val cols   = items.map((i, s) => C(column(i.name, i.e), s))
          (
            List(FlowOp.Join(joinKind, src, alias, on, filter, items.map(_._1))),
            Rows(cols, None, None)
          )

    /** A few operators as `def name(params) = ...`, applied to the rows */
    private def fragment(rows: Rows, avoid: Set[String]): (List[FlowOp], Rows) =
      val ps     = newParams(paramNames, r.nextInt(3))
      val args   = ps.map((_, t) => argument(Env(Nil, functions = false), t, 0))
      val params = ps
        .zip(args)
        .map { case ((n, t), a) =>
          (n, a, t == T.Int32)
        }
      val names1     = ps.map(_._1).toSet ++ avoid
      val in         = rows.copy(alias = None)
      val (first, a) = simple(in, params, names1)
      val (more, b)  =
        if chance(40) then
          simple(a, params, names1)
        else
          (Nil, a)
      (List(FlowOp.Apply(fresh("p"), ps, args, first ++ more)), b)

    private def simple(
        rows: Rows,
        params: List[(String, E, Boolean)],
        avoid: Set[String]
    ): (List[FlowOp], Rows) =
      val env = envOf(rows, params)
      r.nextInt(4) match
        case 0 | 1 =>
          (List(FlowOp.Where(bool(env, 1))), rows)
        case 2 =>
          val n      = names(rows, avoid, 1).head
          val (e, s) = value(env, rows)
          (
            List(FlowOp.Add(Item(n, e, style), toLeft = false)),
            rows.copy(cols = rows.cols :+ C(column(n, e), s))
          )
        case _ =>
          select(rows, env, avoid)

    /** A filter with a subquery over a model or a table */
    private def withSubquery(rows: Rows, env: Env, params: List[(String, E, Boolean)]): E =
      val (src, inner) =
        if models.nonEmpty && chance(65) then
          val m = pick(models)
          (read(m, Env(Nil, params)), Rows(m.cols, m.unique, None))
        else
          (FlowSource.Table(pick(tables)), tableRows(None))
      val alias = pick(aliases.filterNot(rows.alias.contains))
      val pairs =
        for
          x <- rows.cols
          y <- inner.cols
          if x.e.t == y.e.t && x.e.use == Use.Any && y.e.use == Use.Any && x.e.t != T.Float64
        yield (x, y)
      def inside(c: C)  = new E.Col(alias, c.name, c.e.t, c.e.use)
      def outside(c: C) = new E.Col(rows.alias.getOrElse(""), c.name, c.e.t, c.e.use)
      val sub           =
        r.nextInt(5) match
          case 0 | 1 if pairs.nonEmpty =>
            val (x, y) = pick(pairs)
            val p      = FlowPipe(
              src,
              None,
              List(
                FlowOp.Select(
                  List(Item(y.name, new E.Col("", y.name, y.e.t, y.e.use), ItemStyle.Bare)),
                  distinct = false
                )
              )
            )
            subquery(p, E.InQuery(outside(x), p.meaning, chance(40)))
          case 2 | 3 if pairs.nonEmpty && rows.alias.nonEmpty =>
            val (x, y) = pick(pairs)
            val eq     = E.Cmp("=", inside(y), outside(x))
            val more   =
              Option.when(chance(40)) {
                val c = pick(inner.cols)
                if c.e.use == Use.Any && c.e.t != T.Bool then
                  E.Cmp(pick(Seq("<", ">=", "<>")), inside(c), constant(c.e.t))
                else
                  E.IsNull(inside(c), r.nextBoolean())
              }
            val p = FlowPipe(
              src,
              Some(alias),
              List(FlowOp.Where(more.map(E.And(eq, _)).getOrElse(eq)))
            )
            subquery(p, E.Exists(p.meaning, chance(40)))
          case _ =>
            val ys = inner.cols.filter(c => c.e.use == Use.Any && c.e.t != T.Bool)
            val a  =
              if ys.isEmpty then
                Agg("count", None, distinct = false, T.Int64)
              else
                val y = pick(ys)
                Agg(
                  pick(Seq("min", "max")),
                  Some(new E.Col("", y.name, y.e.t, y.e.use)),
                  distinct = false,
                  y.e.t
                )
            val p  = FlowPipe(src, None, List(FlowOp.Group(Nil, List(AggItem("c", a, style)))))
            val s  = subquery(p, E.Scalar(p.meaning, a.t))
            val xs = env.cols.filter(c => c.e.t == a.t && c.e.use == Use.Any)
            if xs.isEmpty then
              E.IsNull(s, r.nextBoolean())
            else
              E.Cmp(pick(Seq("<", "<=", "=", "<>", ">=")), pick(xs).e, s)
      if chance(40) then
        E.And(bool(env, 1), sub)
      else
        sub

    end withSubquery

    /** An order at the end, as a pipeline has none otherwise */
    private def ordered(p: FlowPipe, rows: Rows): FlowPipe =
      if chance(5) then
        p.copy(ops = p.ops :+ FlowOp.Count("c"))
      else if rows.cols.forall(_.e.use == Use.Any) && chance(25) then
        val keys =
          if chance(50) then
            sortKeys(rows)
          else
            sortKeys(rows).take(1)
        p.copy(ops = p.ops :+ FlowOp.Sort(keys, None))
      else if chance(12) then
        pivot(p, rows)
      else
        p

    private def pivot(p: FlowPipe, rows: Rows): FlowPipe =
      val on   = rows.cols.filter(c => c.e.use == Use.Any && Seq(T.Int32, T.Str).contains(c.e.t))
      val keys = rows.cols.filter(_.e.use == Use.Any)
      if on.isEmpty || keys.size < 2 then
        p
      else
        val c      = pick(on)
        val key    = pick(keys.filterNot(_.name == c.name))
        val values =
          if c.e.t == T.Str then
            List("a", "ab", "b")
          else
            List("1", "0", "2")
        val vs    = r.shuffle(values).take(1 + r.nextInt(3)).map(v => Lit(Some(v), c.e.t))
        val small = rows.cols.filter(x => x.small && x.name != c.name && x.name != key.name)
        val agg   =
          if small.isEmpty then
            Agg("count", None, distinct = false, T.Int64)
          else
            val x = pick(small).e
            pick(
              Seq(
                Agg("sum", Some(x), distinct = false, T.Int64),
                Agg("max", Some(x), distinct = false, x.t),
                Agg("count", Some(x), distinct = false, T.Int64)
              )
            )
        p.copy(ops = p.ops :+ FlowOp.Pivot(c.e, vs, List(key.e), agg))

    // Expressions

    /** The columns, parameters, and vals of a type */
    private def names(env: Env, t: T, small: Boolean = false): List[E] =
      val hidden = env.cols.map(_.name).toSet
      val ps     = env.params.map(_._1).toSet
      env.cols.filter(c => c.e.t == t && c.e.use == Use.Any && (c.small || !small)).map(_.e) ++
        env
          .params
          .collect {
            case (n, v, s) if v.t == t && (s || !small) && !hidden(n) =>
              E.Named(Form.Param(n), v)
          } ++ (
          vals.collect {
            case (n, v, s) if v.t == t && (s || !small) && !hidden(n) && !ps(n) =>
              E.Named(Form.Val(n), v)
          }
        )

    private def nameOr(env: Env, t: T, small: Boolean, other: => E): E =
      val ns = names(env, t, small)
      if ns.isEmpty then
        other
      else
        // Names of definitions as often as columns
        val (defined, cols) = ns.partition(_.isInstanceOf[E.Named])
        if defined.nonEmpty && (cols.isEmpty || chance(50)) then
          pick(defined)
        else
          pick(cols)

    /** An integer that stays small: a name, or a sum of one and a constant */
    private def small(env: Env, depth: Int): E =
      val leaf =
        if chance(80) then
          nameOr(env, T.Int32, small = true, int(r.nextInt(9) - 2))
        else
          int(r.nextInt(9) - 2)
      if depth == 0 || chance(45) then
        leaf
      else
        r.nextInt(5) match
          case 0 | 1 =>
            // Precedence: a name in a product may stand for a sum
            E.Arith("*", leaf, int(pick(Seq(-1, 2))), T.Int32)
          case 2 | 3 =>
            E.Arith(pick(Seq("+", "-")), leaf, small(env, depth - 1), T.Int32)
          case _ =>
            E.If(bool(env, 0), leaf, small(env, depth - 1))

    private def call(e: E, method: String): E = E.Named(Form.Method(method), e)

    private def expr(env: Env, t: T, depth: Int): E =
      def leaf = nameOr(env, t, small = false, constant(t))
      val fs   = functions.filter(f => env.functions && f.ret.getOrElse(f.body.t) == t)
      if fs.nonEmpty && depth > 0 && chance(35) then
        callOf(pick(fs), env, depth - 1)
      else if depth == 0 || chance(35) then
        leaf
      else
        t match
          case T.Bool =>
            bool(env, depth)
          case T.Int32 if chance(60) =>
            small(env, depth)
          case T.Str =>
            val s = expr(env, T.Str, depth - 1)
            r.nextInt(9) match
              case 0 =>
                call(E.Call("upper", List(s), T.Str), "upper")
              case 1 =>
                call(E.Call("lower", List(s), T.Str), "lower")
              case 2 =>
                call(
                  E.Call("substring", List(s, int(1 + r.nextInt(2)), int(1)), T.Str),
                  "substring"
                )
              case 3 =>
                call(E.Call("replace", List(s, str("a"), str("b")), T.Str), "replace")
              case 4 =>
                call(E.Call("coalesce", List(s, str(pick(texts))), T.Str), "or_else")
              case 5 =>
                call(E.Cast(small(env, 1), T.Str), "to_string")
              case 6 =>
                def hole(x: E) = E.Call("coalesce", List(E.Cast(x, T.Str), str("")), T.Str)
                E.Named(
                  Form.Interpolated,
                  E.Call("concat", List(str("p"), hole(s), str("-"), hole(small(env, 0))), T.Str)
                )
              case _ =>
                E.If(bool(env, 0), s, leaf)
          case _ =>
            if chance(50) then
              call(E.Call("coalesce", List(leaf, constant(t)), t), "or_else")
            else
              E.If(bool(env, depth - 1), leaf, leaf)
      end if

    end expr

    private def bool(env: Env, depth: Int): E =
      if depth > 0 && chance(45) then
        r.nextInt(5) match
          case 0 =>
            E.And(bool(env, depth - 1), bool(env, depth - 1))
          case 1 | 2 | 3 =>
            E.Or(bool(env, depth - 1), bool(env, depth - 1))
          case _ =>
            E.Not(bool(env, depth - 1))
      else
        val usable = env.cols.filter(c => c.e.use == Use.Any && c.e.t != T.Bool)
        val left   =
          if usable.isEmpty || chance(20) then
            small(env, math.max(depth - 1, 0))
          else
            pick(usable).e
        r.nextInt(8) match
          case 0 =>
            val negate = r.nextBoolean()
            val e      = E.IsNull(left, negate)
            if chance(50) then
              call(
                e,
                if negate then
                  "is_not_null"
                else
                  "is_null"
              )
            else
              e
          case 1 if left.t == T.Str =>
            call(E.Call("starts_with", List(left, expr(env, T.Str, 0)), T.Bool), "starts_with")
          case 2 =>
            nameOr(env.copy(cols = Nil), T.Bool, small = false, E.IsNull(left, true))
          case _ =>
            val right =
              if chance(40) then
                constant(left.t)
              else if left.t == T.Int32 then
                small(env, 1)
              else
                expr(env, left.t, 0)
            // An equality of a column with few values keeps some rows
            val ops =
              if left.t == T.Int32 then
                Seq("=", "=", "<>", "<", "<=", ">", ">=")
              else
                Seq("=", "<>", "<>", "<", "<=", ">", ">=")
            E.Cmp(pick(ops), left, right)
        end match

  end Builder

end FlowProgramGenerator
