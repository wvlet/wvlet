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

import scala.collection.mutable

/**
  * How flow writes an expression that SQL writes out. The value of an [[E.Named]] is its meaning,
  * with the values of vals and parameters in their places
  */
enum Form(val feature: String):
  /** The name of a `val` */
  case Val(name: String) extends Form("val")

  /** The name of a parameter, in the body of the model, function, or fragment that declares it */
  case Param(name: String) extends Form("parameter")

  /** `args.head.name(args.tail)`. The value is a call of these arguments, or a cast of one */
  case Method(name: String) extends Form("method")

  /** `name(args)`. The value is the body, cast to the declared return type */
  case Function(name: String, params: List[(String, T)], args: List[E], returns: Option[T])
      extends Form("def")

  /** `s"a${x}"`. The value is a concat of texts and of coalesce(cast(x), '') */
  case Interpolated extends Form("interpolated string")

  /** A subquery written as a pipeline */
  case Subquery(pipe: FlowPipe) extends Form("flow subquery")

/** An item of select, group by, or agg: `e as name`, `name = e`, or the bare name of a column */
case class Item(name: String, e: E, style: ItemStyle)

enum ItemStyle:
  case As,
    Equals,
    Bare

/** `x.sum as name` or `name = x.sum` */
case class AggItem(name: String, agg: Agg, style: ItemStyle)

enum FlowSource:
  case Table(name: String)

  /** A model. Every reader has the same body but for the values of its parameters */
  case Model(name: String, params: List[(String, T)], args: List[E], named: Boolean, body: FlowPipe)
  case With(name: String, body: FlowPipe)
  case Braces(body: FlowPipe)

  def feature: String =
    this match
      case Table(_) =>
        "table"
      case Model(_, Nil, _, _, _) =>
        "model"
      case Model(_, _, _, named, _) =>
        if named then
          "model with named arguments"
        else
          "model with arguments"
      case With(_, _) =>
        "with"
      case Braces(_) =>
        "braces"

  def pipe: Option[FlowPipe] =
    this match
      case Table(_) =>
        None
      case Model(_, _, _, _, b) =>
        Some(b)
      case With(_, b) =>
        Some(b)
      case Braces(b) =>
        Some(b)

  def withPipe(p: FlowPipe): FlowSource =
    this match
      case t: Table =>
        t
      case m: Model =>
        m.copy(body = p)
      case w: With =>
        w.copy(body = p)
      case Braces(_) =>
        Braces(p)

end FlowSource

/** An operator. Columns of the rows above have no relation name, or that of the pipe's alias */
enum FlowOp(val feature: String):
  case Where(p: E)                                      extends FlowOp("where line")
  case Select(items: List[Item], distinct: Boolean)     extends FlowOp("select line")
  case Add(item: Item, toLeft: Boolean)                 extends FlowOp("add")
  case Exclude(names: List[String])                     extends FlowOp("exclude")
  case Rename(from: String, to: String)                 extends FlowOp("rename")
  case Shift(names: List[String], toRight: Boolean)     extends FlowOp("shift")
  case Dedup                                            extends FlowOp("dedup")
  case Count(name: String)                              extends FlowOp("count line")
  case Group(keys: List[Item], aggs: List[AggItem])     extends FlowOp("agg")
  case Sort(keys: List[SortKey], limit: Option[E])      extends FlowOp("order by line")
  case SetOp(op: String, all: Boolean, right: FlowPipe) extends FlowOp("set operation line")

  /** `pivot on on in (values)`, each value naming a column */
  case Pivot(on: E.Col, values: List[Lit], keys: List[E.Col], agg: Agg) extends FlowOp("pivot")

  /** `filter` and `items` follow the join: it alone has the columns of both sides */
  case Join(
      kind: JoinType,
      right: FlowSource,
      alias: String,
      on: JoinOn,
      filter: Option[E],
      items: List[Item]
  ) extends FlowOp("join line")

  /** A fragment (`def name(params) = ops`) and its use */
  case Apply(name: String, params: List[(String, T)], args: List[E], ops: List[FlowOp])
      extends FlowOp("fragment")

enum JoinOn:
  case Always
  case Condition(e: E)

  /** `on name`, a column of both sides, which then reads as one */
  case Key(name: String)

/** A pipeline: a source and the operators below it */
case class FlowPipe(source: FlowSource, alias: Option[String], ops: List[FlowOp]):
  import FlowPipe.*

  lazy val meaning: Query = State.of(this).run(ops).result

  def outputs: List[Output] = meaning.outputs

  /** The pipe with every expression changed; `f` gets how many models the expression is within */
  def mapExprs(f: (E, Int) => E): FlowPipe = mapped(f, 0)

  private def mapped(f: (E, Int) => E, level: Int): FlowPipe =
    def item(i: Item): Item   = i.copy(e = f(i.e, level))
    def src(s: FlowSource)    = mapSource(s, f, level)
    def op(o: FlowOp): FlowOp =
      o match
        case FlowOp.Where(p) =>
          FlowOp.Where(f(p, level))
        case FlowOp.Select(items, d) =>
          FlowOp.Select(items.map(item), d)
        case FlowOp.Add(i, l) =>
          FlowOp.Add(item(i), l)
        case FlowOp.Group(keys, aggs) =>
          FlowOp.Group(keys.map(item), aggs.map(a => a.copy(agg = a.agg.mapExprs(f(_, level)))))
        case FlowOp.Sort(keys, limit) =>
          FlowOp.Sort(keys, limit.map(f(_, level)))
        case FlowOp.SetOp(o, all, r) =>
          FlowOp.SetOp(o, all, r.mapped(f, level))
        case FlowOp.Join(k, r, a, on, filter, items) =>
          val cond =
            on match
              case JoinOn.Condition(e) =>
                JoinOn.Condition(f(e, level))
              case other =>
                other
          FlowOp.Join(k, src(r), a, cond, filter.map(f(_, level)), items.map(item))
        case FlowOp.Apply(n, ps, args, ops) =>
          // The body has parameters of its own, as a model's
          val body = FlowPipe(FlowSource.Table(""), None, ops).mapped(f, level + 1).ops
          FlowOp.Apply(n, ps, args.map(f(_, level)), body)
        case other =>
          other
    FlowPipe(src(source), alias, ops.map(op))

  end mapped

  def allOps: List[FlowOp] = ops.flatMap {
    case a: FlowOp.Apply =>
      a :: FlowPipe(source, None, a.ops).allOps
    case o =>
      List(o)
  }

end FlowPipe

object FlowPipe:
  private def mapSource(s: FlowSource, f: (E, Int) => E, level: Int): FlowSource =
    s match
      case t: FlowSource.Table =>
        t
      case FlowSource.Model(n, ps, args, named, b) =>
        FlowSource.Model(n, ps, args.map(f(_, level)), named, b.mapped(f, level + 1))
      case other =>
        other.withPipe(other.pipe.get.mapped(f, level))

  /** The rows so far, as a source of the next block */
  private case class State(
      src: Source,
      rel: String,
      cols: List[E.Col],
      last: Option[Query],
      named: Option[String],
      n: Int
  ):
    private def expr(e: E): E = e.transform { case E.Col("", name, t, u) =>
      E.Col(rel, name, t, u)
    }

    private val all: List[(String, E)] = cols.map(c => c.name -> c)

    def result: Query = last.getOrElse(Query(src, None, Body.Select(all, distinct = false)))

    private def next(q: Query, keepsAlias: Boolean = false): State =
      val alias =
        if keepsAlias && named.nonEmpty then
          named.get
        else
          s"r${n + 1}"
      State(
        Source.Derived(q, alias),
        alias,
        q.outputs.map(o => E.Col(alias, o.name, o.t, o.use)),
        Some(q),
        named.filter(_ => keepsAlias),
        n + 1
      )

    private def select(items: List[(String, E)], distinct: Boolean = false): State = next(
      Query(src, None, Body.Select(items, distinct))
    )

    def run(ops: List[FlowOp]): State = ops.foldLeft(this)(_.step(_))

    private def step(op: FlowOp): State =
      op match
        case FlowOp.Where(p) =>
          next(Query(src, Some(expr(p)), Body.Select(all, distinct = false)), keepsAlias = true)
        case FlowOp.Select(items, d) =>
          select(items.map(i => i.name -> expr(i.e)), d)
        case FlowOp.Add(i, toLeft) =>
          val added = i.name -> expr(i.e)
          select(
            if toLeft then
              added :: all
            else
              all :+ added
          )
        case FlowOp.Exclude(names) =>
          select(all.filterNot((n, _) => names.contains(n)))
        case FlowOp.Rename(from, to) =>
          select(
            all.map((n, e) =>
              (
                if n == from then
                  to
                else
                  n
              ) -> e
            )
          )
        case FlowOp.Shift(names, toRight) =>
          val moved = names.flatMap(n => all.filter(_._1 == n))
          val rest  = all.filterNot((n, _) => names.contains(n))
          select(
            if toRight then
              rest ++ moved
            else
              moved ++ rest
          )
        case FlowOp.Dedup =>
          select(all, distinct = true)
        case FlowOp.Count(name) =>
          next(
            Query(
              src,
              None,
              Body.Aggregate(Nil, List(name -> Agg("count", None, false, T.Int64)), None)
            )
          )
        case FlowOp.Group(keys, aggs) =>
          next(
            Query(
              src,
              None,
              Body.Aggregate(
                keys.map(k => k.name -> expr(k.e)),
                aggs.map(a => a.name -> a.agg.mapExprs(expr)),
                None
              )
            )
          )
        case FlowOp.Pivot(on, values, keys, agg) =>
          next(
            Query(
              src,
              None,
              Body.Aggregate(
                keys.map(k => k.name -> expr(k)),
                values.map(v =>
                  // Its name is the value, which no comparison sees
                  s"p_${v.text.get.replace("-", "_")}" ->
                    agg.mapExprs(expr).copy(filter = Some(E.Cmp("=", expr(on), E.Const(v))))
                ),
                None
              )
            )
          )
        case FlowOp.Sort(keys, limit) =>
          val n = limit
            .map(valueOf)
            .map {
              case E.Const(Lit(Some(v), _)) =>
                v.toInt
              case other =>
                throw IllegalArgumentException(s"Not a limit: ${other}")
            }
          next(Query(src, None, Body.Select(all, distinct = false), keys, n))
        case FlowOp.SetOp(op, all, right) =>
          next(Query(Source.Empty, None, Body.SetOp(op, all, result, right.meaning)))
        case FlowOp.Join(kind, right, alias, on, filter, items) =>
          val r                                 = sourceOf(right, alias)
          def key(rel: String, name: String): E = r
            .columns
            .find(_.name == name)
            .map(c => E.Col(rel, name, c.t, c.use))
            .getOrElse(E.Col(rel, name, T.Int32, Use.Any))
          val cond =
            on match
              case JoinOn.Always =>
                None
              case JoinOn.Condition(e) =>
                Some(expr(e))
              case JoinOn.Key(k) =>
                Some(E.Cmp("=", key(rel, k), key(alias, k)))
          // The bare key is one column of both sides
          def bare(e: E): E = e.transform {
            case E.Col("", name, _, _) if on == JoinOn.Key(name) =>
              kind match
                case JoinType.Right =>
                  key(alias, name)
                case JoinType.Full =>
                  val l = key(rel, name)
                  E.Call("coalesce", List(l, key(alias, name)), l.t)
                case _ =>
                  key(rel, name)
          }
          next(
            Query(
              Source.Join(kind, src, r, cond),
              filter.map(e => expr(bare(e))),
              Body.Select(items.map(i => i.name -> expr(bare(i.e))), distinct = false)
            )
          )
        case FlowOp.Apply(_, _, _, ops) =>
          run(ops)

  end State

  private object State:
    def of(p: FlowPipe): State =
      val rel = p.alias.getOrElse("r0")
      val src = sourceOf(p.source, rel)
      State(src, rel, src.columns, None, p.alias, 0)

  private def sourceOf(s: FlowSource, alias: String): Source =
    s match
      case FlowSource.Table(n) =>
        Source.Table(n, alias)
      case other =>
        Source.Derived(other.pipe.get.meaning, alias)

  /** The value under any names */
  def valueOf(e: E): E =
    e match
      case E.Named(_, v) =>
        valueOf(v)
      case other =>
        other

end FlowPipe

/** A query of flow with its definitions, which are those its names stand for */
case class FlowProgram(pipe: FlowPipe):
  /** What the program returns, for [[OracleSql]] */
  def meaning: Query = pipe.meaning

  /** Whether the program has a meaning at all, valid or not */
  def hasMeaning: Boolean =
    try
      meaning.outputs
      true
    catch
      case _: IllegalArgumentException | _: NoSuchElementException =>
        false

  /** The forms, and what [[Query.features]] doesn't tell apart */
  def forms: Set[String] = walked.forms

  /** The names of vals and model parameters that also name a column or an alias */
  def namesOfColumnsToo: Set[String] = (walked.vals ++ walked.modelParams) & walked.others

  /** The names of vals that also name a parameter of a model */
  def namesOfModelParamsToo: Set[String] = walked.vals & walked.modelParams

  private case class Walked(
      forms: Set[String],
      vals: Set[String],
      modelParams: Set[String],
      others: Set[String]
  )

  private lazy val walked: Walked =
    val out              = Set.newBuilder[String]
    val vals             = Set.newBuilder[String]
    val modelParams      = Set.newBuilder[String]
    val others           = mutable.HashSet.empty[String]
    def expr(e: E): Unit = e.foreach {
      case E.Named(f, _) =>
        out += f.feature
        f match
          case Form.Subquery(p) =>
            walk(p)
          case Form.Val(n) =>
            vals += n
          case Form.Function(_, _, args, returns) =>
            args.foreach(expr)
            if returns.nonEmpty then
              out += "def with a return type"
          case Form.Method(n) =>
            out += s".${n}"
          case _ =>
      case _ =>
    }
    def source(s: FlowSource): Unit =
      out += s.feature
      s match
        case FlowSource.Model(_, ps, args, _, _) =>
          modelParams ++= ps.map(_._1)
          args.foreach(expr)
        case _ =>
      s.pipe.foreach(walk)
    def item(i: Item): Unit =
      if i.style == ItemStyle.Equals then
        out += "name = value"
      expr(i.e)
    def walk(p: FlowPipe): Unit =
      source(p.source)
      others ++= p.alias
      others ++= (0 to p.ops.size).flatMap(n => p.copy(ops = p.ops.take(n)).outputs.map(_.name))
      p.ops
        .sliding(2)
        .foreach {
          case List(FlowOp.Group(_, _), FlowOp.Where(_)) =>
            out += "where after agg"
          case List(FlowOp.Sort(_, Some(_)), FlowOp.Where(_)) =>
            out += "where after limit"
          case _ =>
        }
      p.allOps
        .foreach { o =>
          out += o.feature
          o match
            case FlowOp.Where(e) =>
              expr(e)
            case FlowOp.Select(items, _) =>
              items.foreach(item)
            case FlowOp.Add(i, _) =>
              item(i)
            case FlowOp.Group(keys, aggs) =>
              keys.foreach(item)
              aggs.foreach { a =>
                a.agg.exprs.foreach(expr)
                if a.style == ItemStyle.Equals then
                  out += "name = value"
                if a.agg.filter.nonEmpty then
                  out += "count_if"
              }
            case FlowOp.Sort(_, limit) =>
              limit.foreach(expr)
              if limit.exists(_.isInstanceOf[E.Named]) then
                out += "limit by a name"
            case FlowOp.SetOp(_, _, r) =>
              walk(r)
            case FlowOp.Join(_, r, alias, on, filter, items) =>
              source(r)
              others += alias
              filter.foreach(expr)
              items.foreach(item)
              on match
                case JoinOn.Condition(e) =>
                  expr(e)
                case JoinOn.Key(_) =>
                  out += "join on a key"
                case _ =>
            case FlowOp.Apply(_, _, args, _) =>
              args.foreach(expr)
            case _ =>
          end match
        }
    end walk
    walk(pipe)
    Walked(out.result(), vals.result(), modelParams.result(), others.toSet)

  end walked

  /**
    * Whether the names mean what the program says: a column hides a val, a parameter hides a val,
    * and a parameter with the name of a column is an error. Definitions of one name are the same
    */
  def isValid: Boolean =
    try
      meaning.isValid && FlowScope.isWellNamed(pipe) &&
        FlowPrinter(_ => "t")
          .definitions(this)
          .groupBy(_._1)
          .values
          .forall(_.map(_._2).distinct.size == 1)
    catch
      case _: IllegalArgumentException | _: NoSuchElementException =>
        false

end FlowProgram

/** Whether names of vals and parameters are visible where they are used */
object FlowScope:
  /** The columns, and the parameters with the values that the definition around them binds */
  private case class Env(cols: Set[String], params: Map[String, E]):
    def sees(e: E): Boolean =
      e match
        case E.Named(Form.Val(n), _) =>
          !cols(n) && !params.contains(n)
        case E.Named(Form.Param(n), v) =>
          !cols(n) && params.get(n).contains(v)
        case E.Named(Form.Function(_, ps, args, _), body) =>
          args.forall(sees) && Env(Set.empty, bound(ps, args)).sees(body)
        case E.Named(Form.Subquery(p), v) =>
          v.children.forall(sees) && pipe(p, cols, params)
        case E.Col("", n, _, _) =>
          cols(n) && !params.contains(n)
        case other =>
          other.children.forall(sees)

  private def bound(ps: List[(String, T)], args: List[E]): Map[String, E] =
    ps.map(_._1).zip(args).toMap

  def isWellNamed(p: FlowPipe): Boolean = pipe(p, Set.empty, Map.empty)

  private def source(s: FlowSource, outer: Set[String], params: Map[String, E]): Boolean =
    s match
      case FlowSource.Table(_) =>
        true
      case FlowSource.Model(_, ps, args, _, b) =>
        args.forall(Env(outer, params).sees) && pipe(b, Set.empty, bound(ps, args))
      case FlowSource.With(_, b) =>
        pipe(b, Set.empty, params)
      case FlowSource.Braces(b) =>
        pipe(b, outer, params)

  private def pipe(p: FlowPipe, outer: Set[String], params: Map[String, E]): Boolean =
    source(p.source, outer, params) && ops(p.copy(ops = Nil), p.ops, outer, params)

  private def ops(
      above: FlowPipe,
      rest: List[FlowOp],
      outer: Set[String],
      params: Map[String, E]
  ): Boolean =
    rest match
      case Nil =>
        true
      case op :: tail =>
        val mine = above.outputs.map(_.name)
        val env  = Env(outer ++ mine, params)
        val ok   =
          op match
            case FlowOp.Where(e) =>
              env.sees(e)
            case FlowOp.Select(items, _) =>
              items.forall(i => env.sees(i.e))
            case FlowOp.Add(i, _) =>
              !mine.contains(i.name) && env.sees(i.e)
            case FlowOp.Rename(from, to) =>
              mine.contains(from) && !mine.contains(to)
            case FlowOp.Exclude(names) =>
              names.forall(mine.contains)
            case FlowOp.Shift(names, _) =>
              names.forall(mine.contains)
            case FlowOp.Group(keys, aggs) =>
              keys.forall(k => env.sees(k.e)) && aggs.forall(_.agg.exprs.forall(env.sees))
            case FlowOp.Sort(_, limit) =>
              limit.forall(env.sees)
            case FlowOp.SetOp(_, _, r) =>
              pipe(r, outer, params)
            case FlowOp.Join(_, r, _, on, filter, items) =>
              val right = FlowPipe(r, None, Nil).outputs.map(_.name)
              // A bare name is the key: any other could be of both sides
              val both = Env(env.cols ++ right, params)
              source(r, outer, params) && (
                on match
                  case JoinOn.Condition(e) =>
                    both.sees(e)
                  case _ =>
                    true
              ) && filter.forall(both.sees) && items.forall(i => both.sees(i.e))
            case FlowOp.Apply(_, ps, args, body) =>
              args.forall(env.sees) && ops(above, body, Set.empty, bound(ps, args))
            case _ =>
              true
        ok && {
          val below = above.copy(ops = above.ops :+ op)
          val names = below.outputs.map(_.name)
          names.distinct.size == names.size && ops(below, tail, outer, params)
        }

end FlowScope

/** Prints a program. `table` gives the text of a table after `from` */
class FlowPrinter(table: String => String) extends WvletFlow((_, _) => None):
  def print(p: FlowProgram): String =
    val defs = definitions(p).distinct.map(_._2)
    (defs :+ pipe(p.pipe)).mkString("\n")

  /** Names and definitions, each after those it reads */
  def definitions(p: FlowProgram): List[(String, String)] =
    val defs                          = mutable.ListBuffer.empty[(String, String)]
    val withs                         = mutable.ListBuffer.empty[(String, String)]
    def params(ps: List[(String, T)]) =
      if ps.isEmpty then
        ""
      else
        ps.map((n, t) => s"${n}: ${t.flow}").mkString("(", ", ", ")")
    def ofExpr(e: E): Unit =
      e match
        case E.Named(Form.Val(n), v) =>
          ofExpr(v)
          defs += n -> s"val ${n} = ${bare(v)}"
        case E.Named(Form.Function(n, ps, args, ret), v) =>
          args.foreach(ofExpr)
          ofExpr(v)
          val body =
            (v, ret) match
              case (E.Cast(b, _), Some(_)) =>
                b
              case _ =>
                v
          defs += n ->
            s"def ${n}${params(ps)}${ret.map(t => s": ${t.flow}").getOrElse("")} = ${bare(body)}"
        case E.Named(Form.Subquery(q), v) =>
          v.children.foreach(ofExpr)
          ofPipe(q)
        case other =>
          other.children.foreach(ofExpr)
    def ofSource(s: FlowSource): Unit =
      s match
        case FlowSource.Table(_)                 =>
        case FlowSource.Model(n, ps, args, _, b) =>
          args.foreach(ofExpr)
          ofPipe(b)
          defs += n -> s"model ${n}${params(ps)} = {\n${pipe(b)}\n}"
        case FlowSource.With(n, b) =>
          ofPipe(b)
          withs += n -> s"with ${n} as {\n${pipe(b)}\n}"
        case FlowSource.Braces(b) =>
          ofPipe(b)
    def ofPipe(q: FlowPipe): Unit =
      ofSource(q.source)
      q.ops
        .foreach {
          case FlowOp.Where(e) =>
            ofExpr(e)
          case FlowOp.Select(items, _) =>
            items.foreach(i => ofExpr(i.e))
          case FlowOp.Add(i, _) =>
            ofExpr(i.e)
          case FlowOp.Group(keys, aggs) =>
            keys.foreach(k => ofExpr(k.e))
            aggs.foreach(_.agg.exprs.foreach(ofExpr))
          case FlowOp.Sort(_, limit) =>
            limit.foreach(ofExpr)
          case FlowOp.SetOp(_, _, r) =>
            ofPipe(r)
          case FlowOp.Join(_, r, _, on, filter, items) =>
            ofSource(r)
            on match
              case JoinOn.Condition(e) =>
                ofExpr(e)
              case _ =>
            filter.foreach(ofExpr)
            items.foreach(i => ofExpr(i.e))
          case FlowOp.Apply(n, ps, args, ops) =>
            args.foreach(ofExpr)
            ofPipe(FlowPipe(FlowSource.Table(""), None, ops))
            defs += n -> s"def ${n}${params(ps)} = ${ops.map(op).mkString(" | ")}"
          case _ =>
        }
    end ofPipe
    ofPipe(p.pipe)
    (defs ++ withs).toList

  end definitions

  /**
    * Without the parentheses around the whole expression, other than an equality, which would name
    * an item, so that a value or an argument has to keep its own precedence where it is used
    */
  private def bare(e: E): String =
    val s                = expr(e)
    var depth            = 0
    var quoted           = false
    val closesBeforeLast = s
      .init
      .exists { c =>
        if c == '\'' then
          quoted = !quoted
        else if !quoted && c == '(' then
          depth += 1
        else if !quoted && c == ')' then
          depth -= 1
        depth == 0
      }
    val isName = e.isInstanceOf[E.Cmp] && s.matches("(?s)\\(\\w+ = .*")
    if s.startsWith("(") && !closesBeforeLast && !isName then
      s.substring(1, s.length - 1)
    else
      s

  private def pipe(p: FlowPipe): String =
    val as = p.alias.map(a => s" as ${a}").getOrElse("")
    (s"from ${source(p.source)}${as}" :: p.ops.map(op)).mkString("\n")

  private def source(s: FlowSource): String =
    s match
      case FlowSource.Table(n) =>
        table(n)
      case FlowSource.Model(n, Nil, _, _, _) =>
        n
      case FlowSource.Model(n, ps, args, named, _) =>
        val as =
          if named then
            // In the other order: names, not positions, bind them
            ps.zip(args)
              .reverse
              .map { case ((p, _), a) =>
                s"${p} = ${expr(a)}"
              }
          else
            args.map(bare)
        s"${n}(${as.mkString(", ")})"
      case FlowSource.With(n, _) =>
        n
      case FlowSource.Braces(b) =>
        s"{ ${pipe(b)} }"

  private def item(name: String, text: String, style: ItemStyle): String =
    style match
      case ItemStyle.As =>
        s"${text} as ${name}"
      case ItemStyle.Equals =>
        s"${name} = ${text}"
      case ItemStyle.Bare =>
        text

  private def items(is: List[Item]): String = is
    .map { i =>
      val text =
        if i.style == ItemStyle.As then
          bare(i.e)
        else
          expr(i.e)
      item(i.name, text, i.style)
    }
    .mkString(", ")

  private def aggregate(a: Agg): String =
    a.filter match
      case Some(p) =>
        s"count_if(${expr(p)})"
      case None =>
        agg(a)

  private def op(o: FlowOp): String =
    o match
      case FlowOp.Where(p) =>
        s"where ${bare(p)}"
      case FlowOp.Select(is, d) =>
        s"select ${
            if d then
              "distinct "
            else
              ""
          }${items(is)}"
      case FlowOp.Add(i, left) =>
        s"add ${
            if left then
              "to left "
            else
              ""
          }${items(List(i))}"
      case FlowOp.Exclude(ns) =>
        s"exclude ${ns.mkString(", ")}"
      case FlowOp.Rename(a, b) =>
        s"rename ${a} as ${b}"
      case FlowOp.Shift(ns, right) =>
        s"shift ${
            if right then
              "to right "
            else
              ""
          }${ns.mkString(", ")}"
      case FlowOp.Dedup =>
        "dedup"
      case FlowOp.Count(_) =>
        "count"
      case FlowOp.Group(keys, aggs) =>
        val by =
          if keys.isEmpty then
            ""
          else
            s"group by ${items(keys)}\n"
        s"${by}agg ${aggs.map(a => item(a.name, aggregate(a.agg), a.style)).mkString(", ")}"
      case FlowOp.Pivot(on, values, keys, a) =>
        val by =
          if keys.isEmpty then
            ""
          else
            s"\ngroup by ${keys.map(_.name).mkString(", ")}"
        s"pivot on ${on.name} in (${values.map(literal).mkString(", ")})${by}\nagg ${agg(a)}"
      case FlowOp.Sort(keys, limit) =>
        val by = Query(Source.Empty, None, Body.Select(Nil, distinct = false), keys)
        s"${sorted(by).mkString("\n")}${limit.map(n => s"\nlimit ${expr(n)}").getOrElse("")}"
      case FlowOp.SetOp("union", all, r) =>
        s"concat { ${pipe(r)} }${
            if all then
              ""
            else
              "\ndedup"
          }"
      case FlowOp.SetOp(o, all, r) =>
        s"${o}${
            if all then
              " all"
            else
              ""
          } from { ${pipe(r)} }"
      case FlowOp.Join(kind, r, alias, on, filter, is) =>
        val cond =
          on match
            case JoinOn.Always =>
              ""
            case JoinOn.Condition(e) =>
              s" on ${bare(e)}"
            case JoinOn.Key(k) =>
              s" on ${k}"
        val where = filter.map(f => s"\nwhere ${bare(f)}").getOrElse("")
        s"${kind.sql} ${source(r)} as ${alias}${cond}${where}\nselect ${items(is)}"
      case FlowOp.Apply(n, _, args, _) =>
        val as =
          if args.isEmpty then
            ""
          else
            args.map(bare).mkString("(", ", ", ")")
        s"apply ${n}${as}"

  private def call(name: String, args: List[E]): String =
    if args.isEmpty then
      name
    else
      s"${name}(${args.map(bare).mkString(", ")})"

  override protected def named(form: Form, value: E): String =
    (form, value) match
      case (Form.Val(n), _) =>
        n
      case (Form.Param(n), _) =>
        n
      case (Form.Method(n), E.Call(_, x :: args, _)) =>
        s"${dotted(x)}.${call(n, args)}"
      case (Form.Method(n), E.Cast(x, _)) =>
        s"${dotted(x)}.${n}"
      case (Form.Method(n), E.IsNull(x, _)) =>
        s"${dotted(x)}.${n}"
      case (Form.Function(n, _, args, _), _) =>
        call(n, args)
      case (Form.Interpolated, E.Call(_, parts, _)) =>
        parts
          .map {
            case E.Const(Lit(v, _)) =>
              v.getOrElse("")
            case E.Call(_, E.Cast(x, _) :: _, _) =>
              s"$${${expr(x)}}"
            case other =>
              throw NoForm
          }
          .mkString("s\"", "", "\"")
      case (Form.Subquery(p), E.InQuery(x, _, neg)) =>
        s"(${expr(x)} ${
            if neg then
              "not "
            else
              ""
          }in (${pipe(p)}))"
      case (Form.Subquery(p), E.Exists(_, neg)) =>
        s"(${
            if neg then
              "not "
            else
              ""
          }exists { ${pipe(p)} })"
      case (Form.Subquery(p), E.Scalar(_, _)) =>
        s"(${pipe(p)})"
      case _ =>
        throw NoForm

end FlowPrinter
