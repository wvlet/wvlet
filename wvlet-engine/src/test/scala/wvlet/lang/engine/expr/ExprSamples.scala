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
package wvlet.lang.engine.expr

import wvlet.lang.engine.plan.VExprs
import wvlet.lang.engine.runtime.CommonSubexpressions
import wvlet.lang.engine.udf.UserFunction
import wvlet.lang.engine.udf.UserFunctionExpr
import wvlet.lang.engine.udf.UserScalarFunction
import wvlet.lang.engine.vector.*

import java.math.BigDecimal as JBigDecimal
import scala.util.Random

/** An expression with one field of one of its nodes changed, named `Class.field` */
case class Change(field: String, expr: VExpr)

/** Expressions and the near misses of them, over the columns of one batch */
object ExprSamples:
  private val dec = PType.Decimal(10, 2)

  private def big(s: String) = JBigDecimal(s)

  /** The values of each type: two columns, with NULLs, and the constants of expressions */
  private val typed: IndexedSeq[(PType, Seq[Any], Seq[Any])] = IndexedSeq(
    (
      PType.Str,
      Seq("2024-03-15 10:20:30", "Clerk#0001", "a  b", null, "", "%it's"),
      Seq("a b", "a  b", "", "it's", "null", "x", "x,y")
    ),
    (PType.Date, Seq(19797, 9131, 0, null, 10000, 1), Seq(19797, 0, 1)),
    (
      PType.Timestamp,
      Seq(1710498030123456L, 800000000000000L, null, 0L, 1L, 2L),
      Seq(1710498030123456L, 0L, 1L)
    ),
    (PType.Int64, Seq(5L, 17L, 12L, null, -5L, 0L), Seq(5L, -5L, 0L, 17L)),
    (PType.Int32, Seq(5, 17, 12, null, -5, 0), Seq(5, -5, 0, 17)),
    (PType.Float64, Seq(1.25, 22.5, null, 0.0, -0.0, Double.NaN), Seq(1.25, 0.0, -0.0, Double.NaN)),
    (
      dec,
      Seq(big("1.00"), big("2.50"), null, big("0.00"), big("-1.00"), big("99.99")),
      Seq(big("1.00"), big("-1.00"), big("2.50"), big("1.0"))
    ),
    (PType.Bool, Seq(true, false, null, true, false, null), Seq(true, false)),
    (
      PType.AnyT,
      Seq(Seq(3L, 1L), Seq("a"), null, Seq(), Seq(1L), Seq(2.5)),
      Seq(Seq(1L), Seq("1"), Seq(1L, 2L), Seq(0.0), Seq(-0.0), Seq(1), Map("k" -> 1L), "1", 1L)
    )
  )

  val types: IndexedSeq[PType] = typed.map(_._1)

  private val rows = 6

  /** Two columns per type, the second one reversed */
  val batch: Batch = Batch(
    typed.flatMap((t, vs, _) => Seq(Vec.fromValues(t, vs), Vec.fromValues(t, vs.reverse))).toArray,
    rows
  )

  def col(t: PType, second: Boolean = false): VExpr =
    val i =
      types.indexOf(t) * 2 + (
        if second then
          1
        else
          0
      )
    ColRef(i, t, s"c${i}")

  def constants(t: PType): Seq[Any] = typed.find(_._1 == t).map(_._3).getOrElse(Nil)

  private def call(name: String, args: VExpr*): VExpr = ScalarFunctions
    .lookup(name, args)
    .getOrElse(sys.error(s"unknown function ${name}"))

  private def str(s: String) = Const(s, PType.Str)
  private def long(v: Long)  = Const(v, PType.Int64)

  /** A random expression of type `t`. Equal seeds give equal expressions, built anew */
  def generate(t: PType, depth: Int, r: Random): VExpr =
    def pick[A](xs: Seq[A]): A = xs(r.nextInt(xs.size))
    def gen(t: PType): VExpr   = generate(t, depth - 1, r)
    def leaf                   =
      if r.nextBoolean() then
        col(t, r.nextBoolean())
      else
        Const(pick(constants(t)), t)
    if depth == 0 then
      leaf
    else
      r.nextInt(6) match
        case 0 =>
          leaf
        case 1 =>
          val whens = Seq.fill(1 + r.nextInt(2))((gen(PType.Bool), gen(t)))
          CaseWhen(whens, Option.when(r.nextBoolean())(gen(t)), t)
        case 2 =>
          Coalesce(Seq(gen(t), gen(t)), t)
        case _ =>
          t match
            case PType.Bool =>
              // A comparison of the engine's has operands of one type
              val u = pick(types.filterNot(_ == PType.AnyT))
              r.nextInt(11) match
                case 10 =>
                  BetweenExpr(gen(u), gen(u), gen(u), u, u, r.nextBoolean())
                case 0 =>
                  Compare(pick(CmpOp.values.toSeq), gen(u), gen(u))
                case 1 =>
                  NullSafeDistinct(gen(u), gen(u), r.nextBoolean())
                case 2 =>
                  AndExpr(gen(t), gen(t))
                case 3 =>
                  OrExpr(gen(t), gen(t))
                case 4 =>
                  NotExpr(gen(t))
                case 5 =>
                  IsNullExpr(gen(pick(types)), r.nextBoolean())
                case 6 =>
                  InList(gen(u), constants(u).take(2).toSet, r.nextBoolean(), r.nextBoolean())
                case 7 =>
                  InExprs(gen(u), Seq(gen(u), gen(u)), r.nextBoolean())
                case 8 =>
                  LikeExpr(gen(PType.Str), pick(Seq("a%", "CLERK%", "!%%")), r.nextBoolean())
                case _ =>
                  call("contains", gen(PType.Str), gen(PType.Str))
            case PType.Str =>
              r.nextInt(4) match
                case 0 =>
                  CastExpr(gen(pick(types)), t)
                case 1 =>
                  call("replace", gen(t), gen(t), gen(t))
                case 2 =>
                  call("substring", gen(t), long(r.nextInt(3) + 1L), long(r.nextInt(3) + 1L))
                case _ =>
                  call("upper", gen(t))
            case PType.Int64 | PType.Int32 | PType.Float64 =>
              r.nextInt(5) match
                case 0 =>
                  Arith(pick(Seq(ArithOp.Add, ArithOp.Sub, ArithOp.Mul)), gen(t), gen(t), t)
                case 1 =>
                  Negate(gen(t))
                case 2 =>
                  CastExpr(
                    gen(pick(Seq(PType.Str, PType.Float64, dec))),
                    t,
                    tryCast = r.nextBoolean()
                  )
                case 3 if t == PType.Float64 =>
                  call("round", gen(t), Const(r.nextInt(3), PType.Int32))
                case 3 if t == PType.Int64 =>
                  call("date_part", str(pick(Seq("month", "day"))), gen(PType.Timestamp))
                case _ =>
                  Arith(ArithOp.Mod, gen(t), Const(pick(constants(t)), t), t)
            case PType.Timestamp =>
              call("date_trunc", str(pick(Seq("month", "day", "hour"))), gen(t))
            case PType.AnyT =>
              call("list_sort", gen(t), str(pick(Seq("asc", "desc"))))
            case _: PType.Decimal =>
              r.nextInt(3) match
                case 0 =>
                  Negate(gen(t))
                case 1 =>
                  Arith(pick(Seq(ArithOp.Add, ArithOp.Sub)), gen(t), gen(t), t)
                case _ =>
                  CastExpr(
                    gen(pick(Seq(PType.Str, PType.Int64, PType.Float64))),
                    t,
                    r.nextBoolean()
                  )
            case _ =>
              CastExpr(gen(pick(Seq(PType.Str, PType.Timestamp))), t, r.nextBoolean())
    end if

  end generate

  /** What an expression evaluates to over the batch, with the class of each value */
  def values(e: VExpr): Option[String] =
    // On Scala.js a wrong cast isn't a NonFatal error
    try
      val v = e.eval(batch)
      Some(
        (0 until batch.size).map(i => ValueText.typed(v.get(i))).mkString(s"${e.ptype}:", "|", "")
      )
    catch
      case _: Throwable =>
        None

  private def otherTypes(t: PType): Seq[PType] =
    t match
      case d: PType.Decimal =>
        Seq(d.copy(scale = d.scale + 1), d.copy(precision = d.precision + 1), PType.Float64)
      case PType.Timestamp =>
        Seq(PType.TimestampTz, PType.Int64)
      case PType.Int64 =>
        Seq(PType.Int32, PType.Timestamp)
      case PType.Str =>
        Seq(PType.AnyT)
      case _ =>
        Seq(PType.Int64, PType.Str).filterNot(_ == t)

  private def otherChild(e: VExpr): VExpr =
    if types.contains(e.ptype) then
      col(e.ptype, second = e.id == col(e.ptype).id)
    else
      ColRef(types.size * 2, e.ptype, "another")

  private def otherValues(v: Any, t: PType): Seq[Any] =
    val nearby: Seq[Any] =
      v match
        case s: String =>
          Seq(s + " ", s + "'", s + ",")
        case b: JBigDecimal =>
          Seq(b.negate, b.setScale(b.scale + 1), b.add(JBigDecimal.ONE))
        case d: Double =>
          Seq(-d, d + 0.5)
        case l: Long =>
          Seq(-l, l + 1)
        case i: Int =>
          Seq(-i, i + 1)
        case b: Boolean =>
          Seq(!b)
        case xs: Seq[?] =>
          Seq(xs :+ null, Seq(xs))
        case _ =>
          Nil
    val text = ValueText.typed(v)
    (nearby ++ constants(t) :+ null)
      .filterNot(x => ValueText.typed(x) == text)
      .distinctBy(ValueText.typed)

  /** The changes of each field of `e` itself, physical flags and display names included */
  def changes(e: VExpr): Seq[Change] =
    val cls                                  = e.getClass.getSimpleName
    def of(field: String)(xs: VExpr*)        = xs.map(Change(s"${cls}.${field}", _))
    def ops[A](all: Array[A], op: A): Seq[A] = all.toSeq.filterNot(_ == op)
    e match
      case x: ColRef =>
        of("index")(x.copy(index = x.index ^ 1), x.copy(index = x.index + 2)) ++
          of("ptype")(otherTypes(x.ptype).map(t => x.copy(ptype = t))*) ++
          of("name")(x.copy(name = "other"))
      case x: Const =>
        of("value")(otherValues(x.value, x.ptype).map(v => x.copy(value = v))*) ++
          of("ptype")(otherTypes(x.ptype).map(t => x.copy(ptype = t))*)
      case x: RowFn =>
        val key =
          x.f match
            case k: KeyedFn =>
              k.key
            case _ =>
              ""
        def keyed(key: String, v: Boolean = false, rows: Boolean = false, t: PType = PType.AnyT) = x
          .copy(f = KeyedFn.ofLambda(key, v, t, rows)(x.f))
        of("name")(x.copy(name = x.name + "_2")) ++
          of("args")(
            x.copy(args = x.args :+ Const(null, PType.Str)),
            x.copy(args = x.args.map(otherChild) :+ Const(1L, PType.Int64))
          ) ++ of("ptype")(otherTypes(x.ptype).map(t => x.copy(ptype = t))*) ++
          of("nullSafe")(x.copy(nullSafe = !x.nullSafe)) ++ (
            x.ref match
              // A function no reference makes is told apart by the function itself
              case FnRef.Opaque(_) =>
                of("f.key")(keyed(key + "a"), keyed(key + "b")) ++
                  of("f.isVolatile")(keyed(key + "c", v = true)) ++
                  of("f.readsContext")(keyed(key + "d", rows = true)) ++
                  of("f.elementType")(
                    keyed(key + "c", t = PType.Int64),
                    keyed(key + "c", t = PType.Int32)
                  ) ++ of("ref")(x.copy(ref = FnRef.Named("to_list", Nil)))
              // Otherwise the reference makes the function: a near miss is another reference, with
              // the function it makes
              case ref @ FnRef.Scalar(n, a, i) =>
                def remade(r: FnRef.Scalar) =
                  scala.util.Try(x.copy(f = FnRef.resolve(r), ref = r)).toOption
                val others =
                  a.indices
                    .collect {
                      case k if a(k).isInstanceOf[Const] =>
                        val c = a(k).asInstanceOf[Const]
                        otherValues(c.value, c.ptype)
                          .take(2)
                          .flatMap(v => remade(FnRef.Scalar(n, a.updated(k, Const(v, c.ptype)), i)))
                    }
                    .flatten
                of("ref")(others*) ++ of("f")(x.copy(f = FnRef.resolve(ref)))
              case ref @ FnRef.Named(entry, params) =>
                of("ref")(
                  x.copy(ref = FnRef.Named(entry + "_2", params)),
                  x.copy(ref = FnRef.Named(entry, params :+ "x"))
                ) ++ of("f")(x.copy(f = FnRef.resolve(ref)))
          )
      case x: CastExpr =>
        of("child")(x.copy(child = otherChild(x.child))) ++
          of("ptype")(otherTypes(x.ptype).map(t => x.copy(ptype = t))*) ++
          of("tryCast")(x.copy(tryCast = !x.tryCast)) ++
          of("checked")(x.copy(checked = !x.checked)) ++
          of("textBytes")(x.copy(textBytes = !x.textBytes))
      case x: Arith =>
        of("op")(ops(ArithOp.values, x.op).map(o => x.copy(op = o))*) ++
          of("left")(x.copy(left = otherChild(x.left))) ++
          of("right")(x.copy(right = otherChild(x.right))) ++
          of("ptype")(otherTypes(x.ptype).map(t => x.copy(ptype = t))*)
      case x: Negate =>
        of("child")(x.copy(child = otherChild(x.child)))
      case x: Compare =>
        of("op")(ops(CmpOp.values, x.op).map(o => x.copy(op = o))*) ++
          of("left")(x.copy(left = otherChild(x.left))) ++
          of("right")(x.copy(right = otherChild(x.right)))
      case x: BetweenExpr =>
        of("child")(x.copy(child = otherChild(x.child))) ++
          of("lo")(x.copy(lo = otherChild(x.lo))) ++ of("hi")(x.copy(hi = otherChild(x.hi))) ++
          of("loType")(otherTypes(x.loType).map(t => x.copy(loType = t))*) ++
          of("hiType")(otherTypes(x.hiType).map(t => x.copy(hiType = t))*) ++
          of("negate")(x.copy(negate = !x.negate))
      case x: NullSafeDistinct =>
        of("left")(x.copy(left = otherChild(x.left))) ++
          of("right")(x.copy(right = otherChild(x.right))) ++
          of("negate")(x.copy(negate = !x.negate))
      case x: AndExpr =>
        of("left")(x.copy(left = otherChild(x.left))) ++
          of("right")(x.copy(right = otherChild(x.right)), OrExpr(x.left, x.right))
      case x: OrExpr =>
        of("left")(x.copy(left = otherChild(x.left))) ++
          of("right")(x.copy(right = otherChild(x.right)), AndExpr(x.left, x.right))
      case x: NotExpr =>
        of("child")(x.copy(child = otherChild(x.child)))
      case x: IsNullExpr =>
        of("child")(x.copy(child = otherChild(x.child))) ++
          of("negate")(x.copy(negate = !x.negate)) ++ of("deferred")(x.copy(deferred = !x.deferred))
      case x: InList =>
        val reversed = x.values.toSeq.reverse.toSet
        // By ==, which takes 0.0 and -0.0 as equal: such sets are dropped below
        of("child")(x.copy(child = otherChild(x.child))) ++
          of("values")(
            x.copy(values = x.values.drop(1)),
            x.copy(values =
              x.values ++ constants(x.child.ptype).lastOption.filterNot(x.values) + "zz"
            ),
            x.copy(values = x.values.map(v => otherValues(v, x.child.ptype).head))
          ) ++
          of("values order")(Option.when(x.values.size > 1)(x.copy(values = reversed)).toSeq*) ++
          of("hasNullValue")(x.copy(hasNullValue = !x.hasNullValue)) ++
          of("negate")(x.copy(negate = !x.negate)) ++
          of("substringRegions")(x.copy(substringRegions = !x.substringRegions)) ++
          of("asciiBytes")(x.copy(asciiBytes = !x.asciiBytes))
      case x: InExprs =>
        of("child")(x.copy(child = otherChild(x.child))) ++
          of("list")(
            x.copy(list = x.list.tail :+ otherChild(x.child)),
            x.copy(list = x.list.take(1))
          ) ++ of("negate")(x.copy(negate = !x.negate))
      case x: Materialized =>
        of("v")(Materialized(Vec.constant(x.ptype, null, batch.size)))
      case x: CaseWhen =>
        val (c, v) = x.whens.head
        of("whens")(
          x.copy(whens = (otherChild(c), v) +: x.whens.tail),
          x.copy(whens = (c, otherChild(v)) +: x.whens.tail),
          x.copy(whens = x.whens :+ (c, otherChild(v)))
        ) ++
          of("elseExpr")(
            x.elseExpr match
              case Some(_) =>
                x.copy(elseExpr = None)
              case None =>
                x.copy(elseExpr = Some(v))
          ) ++ of("ptype")(otherTypes(x.ptype).map(t => x.copy(ptype = t))*) ++
          of("maskNulls")(x.copy(maskNulls = !x.maskNulls)) ++
          of("selectConsts")(x.copy(selectConsts = !x.selectConsts)) ++
          of("lookup")(x.copy(lookup = !x.lookup))
      case x: Coalesce =>
        of("args")(
          x.copy(args = x.args.reverse :+ otherChild(x.args.head)),
          x.copy(args = x.args.take(1))
        ) ++ of("ptype")(otherTypes(x.ptype).map(t => x.copy(ptype = t))*)
      case x: LikeExpr =>
        of("child")(x.copy(child = otherChild(x.child))) ++
          of("pattern")(x.copy(pattern = x.pattern + "%"), x.copy(pattern = x.pattern + "' ")) ++
          of("negate")(x.copy(negate = !x.negate)) ++
          of("caseInsensitive")(x.copy(caseInsensitive = !x.caseInsensitive)) ++
          of("escape")(
            x.copy(escape =
              if x.escape.contains('!') then
                Some('#')
              else
                Some('!')
            )
          )
      case x: FusedDecimalMul =>
        of("x")(x.copy(x = otherChild(x.x))) ++
          of("inner")(
            x.copy(inner =
              x.inner
                .copy(op =
                  if x.inner.op == ArithOp.Add then
                    ArithOp.Sub
                  else
                    ArithOp.Add
                )
            )
          ) ++ of("innerLeft")(x.copy(innerLeft = !x.innerLeft)) ++
          of("ptype")(x.copy(ptype = PType.Decimal(38, 4)))
      case x: FusedArith =>
        of("tree")(x.copy(tree = Negate(x.tree)))
      case x: CompiledExpr =>
        of("tree")(x.copy(tree = Negate(x.tree)))
      case x: CompiledExpr.TempRef =>
        of("k")(x.copy(k = x.k + 1)) ++
          of("ptype")(otherTypes(x.ptype).map(t => x.copy(ptype = t))*)
      case x: CompiledOutput =>
        of("tree")(x.copy(tree = Negate(x.tree))) ++
          of("layer")(
            x.copy(layer = CompiledLayer(x.layer.outputs, x.layer.temps, anchored = true))
          ) ++ of("j")(x.copy(j = x.j + 1))
      case x: TempColumn =>
        of("tree")(x.copy(tree = Negate(x.tree))) ++ of("layer")(x.copy(layer = layerOf(x.tree)))
      case x: CommonSubexpressions.SharedRef =>
        of("k")(x.copy(k = x.k + 1)) ++
          of("ptype")(otherTypes(x.ptype).map(t => x.copy(ptype = t))*)
      case x: PerDictEntry =>
        of("inner")(x.copy(inner = NotExpr(x.inner))) ++
          of("column")(x.copy(column = x.column + 1)) ++
          of("local")(x.copy(local = otherChild(x.local)))
      case x: PerSharedDictEntry =>
        of("inner")(x.copy(inner = NotExpr(x.inner))) ++
          of("column")(x.copy(column = x.column + 1)) ++
          of("local")(x.copy(local = otherChild(x.local)))
      case x: wvlet.lang.engine.distributed.InKeyBloom =>
        val more = wvlet.lang.engine.distributed.KeyBloom(x.bloom.words.clone())
        more.add(2L)
        of("child")(x.copy(child = otherChild(x.child))) ++ of("bloom")(x.copy(bloom = more))
      case x: UserFunctionExpr =>
        of("fn")(x.copy(fn = udf("other_len"))) ++
          of("args")(x.copy(args = x.args.map(otherChild))) ++
          of("ptype")(x.copy(ptype = PType.Int32))
      case other =>
        throw IllegalArgumentException(s"ExprSamples.changes doesn't know ${cls}")
    end match

  end changes

  /** The fields that aren't part of an id, each with the reason */
  val excluded: Map[String, String] = Map(
    "ColRef.name"               -> "the index is the column",
    "RowFn.f"                   -> "made again of its reference",
    "IsNullExpr.deferred"       -> "a way to evaluate",
    "InList.substringRegions"   -> "a way to evaluate",
    "InList.asciiBytes"         -> "a way to evaluate",
    "InList.values order"       -> "a set",
    "CaseWhen.maskNulls"        -> "a way to evaluate",
    "CaseWhen.selectConsts"     -> "a way to evaluate",
    "CaseWhen.lookup"           -> "a way to evaluate",
    "PerDictEntry.column"       -> "inner has the value",
    "PerDictEntry.local"        -> "inner has the value",
    "PerSharedDictEntry.column" -> "inner has the value",
    "PerSharedDictEntry.local"  -> "inner has the value",
    "CompiledOutput.layer"      -> "tree has the value",
    "CompiledOutput.j"          -> "tree has the value",
    "TempColumn.layer"          -> "a way to evaluate"
  )

  /**
    * The changes of each field of each node of `e`, without those that happen to change nothing (by
    * the fields, as ids are what is tested)
    */
  def nearMisses(e: VExpr): Seq[Change] = changedNodes(e).filter { c =>
    val d = IdDisagreements.differences(e, c.expr)
    d.nonEmpty && (d != Seq("InList.values order") || excluded.contains(c.field))
  }

  private def changedNodes(e: VExpr): Seq[Change] =
    changes(e) ++
      e.children
        .indices
        .flatMap { i =>
          changedNodes(e.children(i)).map { c =>
            var k = -1
            Change(
              c.field,
              VExprs.mapChildren(
                e,
                x =>
                  k += 1
                  if k == i then
                    c.expr
                  else
                    x
              )
            )
          }
        }

  /** One expression of every class, not evaluated by the tests that use it */
  private def keyBloom: wvlet.lang.engine.distributed.KeyBloom =
    val bloom = wvlet.lang.engine.distributed.KeyBloom.empty(1024)
    bloom.add(1L)
    bloom

  def oneOfEach: Seq[VExpr] =
    val s     = col(PType.Str)
    val b     = col(PType.Bool)
    val d     = col(dec)
    val inner = Arith(
      ArithOp.Add,
      Const(big("1.00"), dec),
      col(dec, second = true),
      PType.Decimal(11, 2)
    )
    val like = LikeExpr(s, "a%", negate = false)
    Seq(
      s,
      Const("x", PType.Str),
      call("date_trunc", str("month"), col(PType.Timestamp)),
      CastExpr(s, PType.Int64),
      Arith(ArithOp.Add, col(PType.Int64), col(PType.Int64), PType.Int64),
      Negate(d),
      Compare(CmpOp.Eq, s, s),
      NullSafeDistinct(s, s, negate = false),
      BetweenExpr(s, s, s, PType.Str, PType.Str, negate = false),
      AndExpr(b, b),
      OrExpr(b, b),
      NotExpr(b),
      IsNullExpr(s, negate = false),
      InList(s, Set("a", "b"), hasNullValue = false, negate = false),
      InExprs(s, Seq(s, s), negate = false),
      Materialized(Vec.constant(PType.Str, "a", batch.size)),
      CaseWhen(Seq((b, s)), None, PType.Str),
      Coalesce(Seq(s, Const("x", PType.Str)), PType.Str),
      like,
      FusedDecimalMul(d, inner, innerLeft = false, PType.Decimal(21, 4)),
      FusedArith(
        Arith(
          ArithOp.Mul,
          Arith(ArithOp.Add, col(PType.Int64), col(PType.Int64), PType.Int64),
          col(PType.Int64),
          PType.Int64
        )
      ),
      CompiledExpr(
        Arith(
          ArithOp.Sub,
          Arith(ArithOp.Add, col(PType.Int64), col(PType.Int64), PType.Int64),
          col(PType.Int64),
          PType.Int64
        )
      ),
      CompiledExpr.TempRef(0, PType.Int64), {
        val t = Arith(ArithOp.Mod, col(PType.Int64), Const(7L, PType.Int64), PType.Int64)
        CompiledOutput(layerOf(t), 0, t)
      },
      TempColumn(Arith(ArithOp.Div, col(PType.Int64), Const(3L, PType.Int64), PType.Int64)),
      CommonSubexpressions.SharedRef(0, PType.Str),
      PerDictEntry(like, 0, like),
      PerSharedDictEntry(like, 0, like),
      wvlet.lang.engine.distributed.InKeyBloom(col(PType.Int64), keyBloom),
      UserFunctionExpr(udf("len"), Seq(s), PType.Int64)
    )

  end oneOfEach

  // A layer of one output over no temporaries
  private def layerOf(t: VExpr): CompiledLayer = CompiledLayer(
    IndexedSeq(t),
    IndexedSeq.empty,
    anchored = false
  )

  private def udf(name: String): UserScalarFunction =
    UserFunction.scalarRows(name, Seq("s" -> "string"), "long", deterministic = true)(args =>
      Option(args(0)).map(_.toString.length.toLong).orNull
    )

end ExprSamples
