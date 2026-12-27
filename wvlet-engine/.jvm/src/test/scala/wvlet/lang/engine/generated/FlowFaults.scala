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

/**
  * Changes to a program that a wrong compiler could make. Each changes every use of a definition
  * alike, so that the program still has one text
  */
object FlowFaults:
  private def everywhere(f: FlowOp => List[FlowOp])(p: FlowPipe): FlowPipe =
    def source(s: FlowSource): FlowSource = s
      .pipe
      .map(b => s.withPipe(everywhere(f)(b)))
      .getOrElse(s)
    p.copy(
      source = source(p.source),
      ops = p
        .ops
        .map {
          case FlowOp.SetOp(op, all, right) =>
            FlowOp.SetOp(op, all, everywhere(f)(right))
          case j: FlowOp.Join =>
            j.copy(right = source(j.right))
          case a: FlowOp.Apply =>
            a.copy(ops = everywhere(f)(FlowPipe(FlowSource.Table("t1"), None, a.ops)).ops)
          case o =>
            o
        }
        .flatMap(f)
    )

  private def operators(f: PartialFunction[FlowOp, List[FlowOp]])(p: FlowProgram): FlowProgram =
    FlowProgram(everywhere(o => f.applyOrElse(o, List(_)))(p.pipe))

  private def exprs(f: PartialFunction[E, E])(p: FlowProgram): FlowProgram = FlowProgram(
    p.pipe.mapExprs((e, _) => e.transform(f))
  )

  private def sources(f: PartialFunction[FlowSource, FlowSource])(p: FlowProgram): FlowProgram =
    def pipe(p: FlowPipe): FlowPipe = p.copy(
      source = f.applyOrElse(p.source, identity),
      ops = p
        .ops
        .map {
          case j: FlowOp.Join =>
            j.copy(right = f.applyOrElse(j.right, identity))
          case o =>
            o
        }
    )
    FlowProgram(pipe(p.pipe))

  val all: List[(String, FlowProgram => FlowProgram)] = List(
    "a dropped where" ->
      operators { case FlowOp.Where(_) =>
        Nil
      },
    "a dropped dedup" ->
      operators { case FlowOp.Dedup =>
        Nil
      },
    "a dropped shift" ->
      operators { case FlowOp.Shift(_, _) =>
        Nil
      },
    "add on the other side" ->
      operators { case FlowOp.Add(i, toLeft) =>
        List(FlowOp.Add(i, !toLeft))
      },
    "concat without its duplicates" ->
      operators { case FlowOp.SetOp("union", true, right) =>
        List(FlowOp.SetOp("union", false, right))
      },
    "a left join as an inner join" ->
      operators {
        case j: FlowOp.Join if j.kind == JoinType.Left =>
          List(j.copy(kind = JoinType.Inner))
      },
    "a dropped fragment" ->
      operators { case FlowOp.Apply(_, _, _, List(FlowOp.Where(_))) =>
        Nil
      },
    "a val with another value" ->
      exprs { case E.Named(Form.Val(n), E.Const(Lit(Some(v), T.Int32))) =>
        E.Named(Form.Val(n), E.Const(Lit(Some((v.toInt + 1).toString), T.Int32)))
      },
    "named arguments by position" ->
      sources {
        case m: FlowSource.Model if m.named && m.params.size == 2 =>
          val args  = m.args.reverse
          val bound = m.params.map(_._1).zip(args).toMap
          m.copy(
            named = false,
            args = args,
            body = m.body.mapExprs((e, level) => FlowProgramGenerator.bind(e, bound, level))
          )
      },
    "a dropped return type" ->
      exprs { case E.Named(Form.Function(n, ps, args, Some(_)), E.Cast(body, _)) =>
        E.Named(Form.Function(n, ps, args, None), body)
      },
    "a dropped or_else" ->
      exprs { case E.Named(Form.Method("or_else"), E.Call(_, x :: _, _)) =>
        x
      }
  )

end FlowFaults
