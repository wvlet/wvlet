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

import wvlet.uni.test.check.Shrink

/** Smaller candidates of a failing program. Many are invalid (see [[FlowProgram.isValid]]) */
object FlowShrink:
  val program: Shrink[FlowProgram] = Shrink(p => pipes(p.pipe).map(FlowProgram(_)))

  private def drops[A](xs: List[A]): LazyList[List[A]] =
    LazyList.tabulate(xs.size)(i => xs.patch(i, Nil, 1))

  private def updates[A](xs: List[A])(f: A => LazyList[A]): LazyList[List[A]] =
    LazyList.tabulate(xs.size)(i => f(xs(i)).map(x => xs.updated(i, x))).flatten

  /** The operators with the values of the parameters in their places */
  private def withoutParams(p: FlowPipe): FlowPipe = p.mapExprs((e, level) =>
    FlowProgramGenerator.mapParams(e, level)((_, v) => v)
  )

  /** The operators of a source where it is used. Braces are of the definition around them */
  private def bodyOf(s: FlowSource): Option[FlowPipe] =
    s match
      case FlowSource.Braces(b) =>
        Some(b)
      case _ =>
        s.pipe.map(withoutParams)

  private def pipes(p: FlowPipe): LazyList[FlowPipe] =
    LazyList.from(bodyOf(p.source)) #:::
      LazyList
        .from(p.ops)
        .flatMap {
          case FlowOp.SetOp(_, _, right) =>
            Some(right)
          case FlowOp.Join(_, right, _, _, _, _) =>
            bodyOf(right)
          case _ =>
            None
        } #::: LazyList.tabulate(p.ops.size)(i => p.copy(ops = p.ops.take(i))) #:::
      drops(p.ops).map(ops => p.copy(ops = ops)) #:::
      LazyList.from(p.alias).map(_ => p.copy(alias = None)) #:::
      sources(p.source).map(s => p.copy(source = s)) #:::
      LazyList
        .tabulate(p.ops.size)(i => operators(p.ops(i)).map(o => p.copy(ops = p.ops.patch(i, o, 1))))
        .flatten

  private def sources(s: FlowSource): LazyList[FlowSource] =
    s match
      case FlowSource.Table(_) =>
        LazyList.empty
      case _ =>
        LazyList(FlowSource.Table("t1")) #::: (
          s match
            case FlowSource.Braces(_) =>
              LazyList.empty
            case _ =>
              LazyList.from(bodyOf(s)).map(FlowSource.Braces(_))
        ) #::: pipes(s.pipe.get).map(s.withPipe)

  private def operators(o: FlowOp): LazyList[List[FlowOp]] =
    def item(i: Item): LazyList[Item] = exprs(i.e).map(e => i.copy(e = e))
    val smaller: LazyList[FlowOp]     =
      o match
        case FlowOp.Where(p) =>
          exprs(p).map(FlowOp.Where(_))
        case FlowOp.Select(items, distinct) =>
          LazyList.from(Option.when(distinct)(FlowOp.Select(items, false))) #:::
            drops(items).map(FlowOp.Select(_, distinct)) #:::
            updates(items)(item).map(FlowOp.Select(_, distinct))
        case FlowOp.Add(i, toLeft) =>
          item(i).map(FlowOp.Add(_, toLeft))
        case FlowOp.Exclude(names) =>
          drops(names).map(FlowOp.Exclude(_))
        case FlowOp.Shift(names, toRight) =>
          drops(names).map(FlowOp.Shift(_, toRight))
        case FlowOp.Group(keys, aggs) =>
          drops(keys).map(FlowOp.Group(_, aggs)) #::: drops(aggs).map(FlowOp.Group(keys, _)) #:::
            updates(keys)(item).map(FlowOp.Group(_, aggs)) #:::
            updates(aggs)(a =>
              LazyList
                .from(a.agg.arg)
                .flatMap(exprs)
                .map(e => a.copy(agg = a.agg.copy(arg = Some(e))))
            ).map(FlowOp.Group(keys, _))
        case FlowOp.Sort(keys, limit) =>
          LazyList.from(limit.map(_ => FlowOp.Sort(keys, None))) #:::
            drops(keys).map(FlowOp.Sort(_, limit))
        case FlowOp.SetOp(op, all, right) =>
          pipes(right).map(FlowOp.SetOp(op, all, _))
        case FlowOp.Pivot(on, values, keys, agg) =>
          drops(values).map(FlowOp.Pivot(on, _, keys, agg))
        case j: FlowOp.Join =>
          LazyList.from(j.filter.map(_ => j.copy(filter = None))) #:::
            drops(j.items).map(is => j.copy(items = is)) #:::
            sources(j.right).map(s => j.copy(right = s)) #:::
            LazyList.from(j.filter).flatMap(exprs).map(e => j.copy(filter = Some(e))) #::: (
              j.on match
                case JoinOn.Condition(e) =>
                  exprs(e).map(x => j.copy(on = JoinOn.Condition(x)))
                case _ =>
                  LazyList.empty
            ) #::: updates(j.items)(item).map(is => j.copy(items = is))
        case a: FlowOp.Apply =>
          drops(a.ops).map(ops => a.copy(ops = ops)) #:::
            updates(a.ops)(x =>
              operators(x).collect { case List(one) =>
                one
              }
            ).map(ops => a.copy(ops = ops))
        case _ =>
          LazyList.empty
    val inlined =
      o match
        case a: FlowOp.Apply =>
          LazyList(withoutParams(FlowPipe(FlowSource.Table("t1"), None, a.ops)).ops)
        case _ =>
          LazyList.empty
    // Without its last item or key, an operator is no text
    inlined #::: smaller.filter(hasText).map(List(_))

  end operators

  private def hasText(o: FlowOp): Boolean =
    o match
      case FlowOp.Select(items, _) =>
        items.nonEmpty
      case FlowOp.Exclude(names) =>
        names.nonEmpty
      case FlowOp.Shift(names, _) =>
        names.nonEmpty
      case FlowOp.Group(_, aggs) =>
        aggs.nonEmpty
      case FlowOp.Sort(keys, _) =>
        keys.nonEmpty
      case FlowOp.Pivot(_, values, _, _) =>
        values.nonEmpty
      case j: FlowOp.Join =>
        j.items.nonEmpty
      case a: FlowOp.Apply =>
        a.ops.nonEmpty
      case _ =>
        true

  /** Smaller expressions of the same type */
  private def exprs(e: E): LazyList[E] =
    def descendants(x: E): LazyList[E] =
      val children =
        x match
          case E.Named(_: Form.Function, _) =>
            x.children.map(FlowProgramGenerator.mapParams(_)((_, v) => v))
          case _ =>
            x.children
      LazyList.from(children).flatMap(c => c #:: descendants(c))
    descendants(e).filter(_.t == e.t) #::: (
      e match
        case E.Named(Form.Subquery(p), v) =>
          val types = p.outputs.map(_.t)
          pipes(p)
            .filter(q => FlowProgram(q).hasMeaning && q.outputs.map(_.t) == types)
            .map(FlowProgramGenerator.subquery(_, v))
        case E.Named(_, _) =>
          // The definition is the same wherever it is used
          LazyList.empty
        case _ =>
          LazyList
            .tabulate(e.children.size)(i =>
              exprs(e.children(i)).map(c => e.withChildren(e.children.updated(i, c)))
            )
            .flatten
    )

end FlowShrink
