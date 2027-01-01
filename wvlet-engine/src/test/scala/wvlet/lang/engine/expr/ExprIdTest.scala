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

import wvlet.lang.engine.exec.AggCall
import wvlet.lang.engine.exec.BuildKeyMatch
import wvlet.lang.engine.exec.FrameSpec
import wvlet.lang.engine.exec.SortDir
import wvlet.lang.engine.exec.SortKey
import wvlet.lang.engine.exec.WindowCall
import wvlet.lang.engine.udf.UserFunction
import wvlet.lang.engine.udf.UserFunctionExpr
import wvlet.lang.engine.vector.Interval
import wvlet.lang.engine.runtime.CommonSubexpressions
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import java.math.BigDecimal as JBigDecimal
import scala.compiletime.testing.typeChecks
import scala.util.Random

/**
  * Expressions with different values have different ids, and an expression built again has an equal
  * one. Either alone would pass for ids that are wrong: all equal, or all different
  */
class ExprIdTest extends UniTest:
  import ExprSamples.*

  // Scala.js has one class of numbers
  private val isJS = 1.0.toString == "1"

  // Where a call that doesn't bind is slow: throwing takes the most time there
  private val isNative = System.getProperty("java.vm.name") == "Scala Native"

  private def constId(v: Any): ExprId = Const(v, PType.AnyT).id

  test("change the id with every field that isn't excluded") {
    var changed = Set.empty[String]
    oneOfEach.foreach { e =>
      val fields = e.asInstanceOf[Product].productElementNames.toSet
      val cs     = changes(e)
      // Each constructor field has a change, so a new field fails here
      val named =
        cs.map(_.field.stripPrefix(s"${e.getClass.getSimpleName}."))
          .map(_.takeWhile(c => c != '.' && c != ' '))
          .toSet
      (e.getClass.getSimpleName -> (fields -- named)) shouldBe
        (e.getClass.getSimpleName -> Set.empty[String])
      cs.foreach { c =>
        (c.field -> (c.expr.id == e.id)) shouldBe (c.field -> excluded.contains(c.field))
        changed += c.field
      }
      // Two changes of one field differ from each other too
      cs.groupBy(_.field)
        .foreach { (f, xs) =>
          if !excluded.contains(f) then
            (f -> xs.map(_.expr.id).distinct.size) shouldBe (f -> xs.size)
        }
    }
    // No stale exclusion
    (excluded.keySet -- changed) shouldBe Set.empty
  }

  test("give an expression built again an equal id") {
    val unmatched = oneOfEach
      .zip(oneOfEach)
      .collect {
        case (a, b) if a.id != b.id || a.id.hashCode != b.id.hashCode =>
          a.getClass.getSimpleName
      }
    // A materialized vector equals only itself
    unmatched shouldBe Seq("Materialized")
    val m = Materialized(Vec.constant(PType.Str, "a", 1))
    Materialized(m.v).id shouldBe m.id
  }

  test("tell expressions of different classes apart") {
    val ids = oneOfEach.map(_.id)
    ids.distinct.size shouldBe ids.size - 2 // the two dictionary wrappers of one LIKE, and the LIKE
    // Of the same children, type, and options
    val b    = col(PType.Bool)
    val same =
      Seq[VExpr](
        NotExpr(b),
        Negate(b),
        CastExpr(b, PType.Bool),
        IsNullExpr(b, negate = false),
        Coalesce(Seq(b), PType.Bool),
        RowFn("not", Seq(b), PType.Bool, _ => true),
        InList(b, Set.empty, hasNullValue = false, negate = false),
        LikeExpr(b, "", negate = false),
        AndExpr(b, b),
        OrExpr(b, b),
        Coalesce(Seq(b, b), PType.Bool),
        NullSafeDistinct(b, b, negate = false),
        InExprs(b, Seq(b), negate = false),
        CaseWhen(Seq((b, b)), None, PType.Bool),
        RowFn("and", Seq(b, b), PType.Bool, _ => true),
        Const(0, PType.Bool),
        ColRef(0, PType.Bool, "c"),
        CommonSubexpressions.SharedRef(0, PType.Bool)
      ) ++ CmpOp.values.map(Compare(_, b, b)) ++ ArithOp.values.map(Arith(_, b, b, PType.Bool))
    same.map(_.id).distinct.size shouldBe same.size
  }

  test("give a wrapper the id of what it replaces") {
    oneOfEach.foreach {
      case f: FusedDecimalMul =>
        f.id shouldBe Arith(ArithOp.Mul, f.x, f.inner, f.ptype).id
        f.copy(innerLeft = true).id shouldBe Arith(ArithOp.Mul, f.inner, f.x, f.ptype).id
      case f: FusedArith =>
        f.id shouldBe f.tree.id
      case c: CompiledExpr =>
        c.id shouldBe c.tree.id
      case c: CompiledOutput =>
        c.id shouldBe c.tree.id
      case c: TempColumn =>
        c.id shouldBe c.tree.id
      case p: PerDictEntry =>
        p.id shouldBe p.inner.id
      case p: PerSharedDictEntry =>
        p.id shouldBe p.inner.id
      case _ =>
    }
  }

  test("match a build key filter with itself only") {
    def filter = BuildKeyMatch(IndexedSeq(BuildKeyMatch.Source(IndexedSeq(col(PType.Int64)))))
    val f      = filter
    f.id shouldBe f.id
    f.id == filter.id shouldBe false
    ValueId.of(f) shouldBe None
  }

  test("compare constants by class and value") {
    val values = Seq[Any](
      1,
      1L,
      "1",
      true,
      "true",
      JBigDecimal("1.0"),
      JBigDecimal("1.00"),
      JBigDecimal("1"),
      // The digits of 1.0 at another scale
      JBigDecimal("10"),
      java.math.BigInteger.ONE,
      0.0,
      -0.0,
      0.5,
      Double.NaN,
      "NaN",
      null,
      "null",
      "",
      Interval(0, 0, 1L),
      Interval(1, 0, 0L),
      Interval(0, 0, 2L),
      Interval(1, 0, 1L),
      Interval(0, 0, 0L),
      Nil,
      Seq(null),
      Seq(1),
      Seq(1L),
      Seq("1"),
      Seq(Seq(1)),
      Seq("a,b"),
      Seq("a", "b"),
      Seq(0.0),
      Seq(-0.0),
      Map("a" -> 1),
      Map("a" -> 1L),
      Map("a" -> 1, "b" -> 2),
      Map("b" -> 2, "a" -> 1),
      Seq("a", 1)
    )
    for wrap <- Seq[Any => Any](identity, Seq(_), v => Map("k" -> v), v => Seq(0, v)) do
      values.map(v => constId(wrap(v))).distinct.size shouldBe values.size
    if !isJS then
      constId(1) == constId(1.0) shouldBe false
      constId(Seq(1)) == constId(Seq(1.0)) shouldBe false
      constId(0.5) == constId(0.5f) shouldBe false
    // Equal values built in other ways
    constId(List("a", 1L)) shouldBe constId(Vector("a", 1L))
    constId(0.0 / 0.0) shouldBe constId(Double.NaN)
    constId(JBigDecimal("1.0")) shouldBe constId(JBigDecimal.valueOf(10L, 1))
    constId(StringBuilder("ab").result()) shouldBe constId("ab")
    // The type of a constant counts, also of NULL
    Const(null, PType.Str).id == Const(null, PType.Int64).id shouldBe false
    Const(1L, PType.Int64).id == Const(1L, PType.Timestamp).id shouldBe false
  }

  test("match a value of an unknown class by reference only") {
    val bytes = Array[Byte](1)
    constId(bytes) shouldBe constId(bytes)
    constId(bytes) == constId(Array[Byte](1)) shouldBe false
    constId(Seq(bytes)) == constId(Seq(Array[Byte](1))) shouldBe false
    ValueId.of(Const(Seq(bytes), PType.AnyT)) shouldBe None
    val f: Int => Int = _ + 1
    constId(f) == constId((x: Int) => x + 1) shouldBe false
  }

  test("match IN lists in any order") {
    val c            = col(PType.AnyT)
    def in(vs: Any*) = InList(c, vs.toSet, hasNullValue = false, negate = false).id
    in(1, 2) shouldBe in(2, 1)
    in(1, 2) == in(1) shouldBe false
    in(1) == in(1L) shouldBe false
    in("x", "y") == in("x,y") shouldBe false
    in() == in(null) shouldBe false
  }

  test("have no compile-time identity for functions, arrays, and Any") {
    typeChecks("summon[Identity[Seq[Option[String]]]]") shouldBe true
    typeChecks("summon[Identity[(String, Boolean, PType)]]") shouldBe true
    typeChecks("summon[Identity[Any]]") shouldBe false
    typeChecks("summon[Identity[Seq[Any]]]") shouldBe false
    typeChecks("summon[Identity[(String, Any)]]") shouldBe false
    typeChecks("summon[Identity[Array[Byte]]]") shouldBe false
    typeChecks("summon[Identity[Array[Any] => Any]]") shouldBe false
    typeChecks("summon[Identity[Option[Int => Int]]]") shouldBe false
    typeChecks("summon[Identity[Object]]") shouldBe false
  }

  test("need an id in every expression class") {
    typeChecks("""
      class C extends VExpr:
        def ptype: PType = PType.Bool
        def eval(b: Batch): Vec = ???
        def display: String = ""
        def id: ExprId = ExprId.of("c", ptype, 1)
    """) shouldBe true
    typeChecks("""
      class C extends VExpr:
        def ptype: PType = PType.Bool
        def eval(b: Batch): Vec = ???
        def display: String = ""
    """) shouldBe false
    typeChecks("""new ExprId("c", IdKey.value(1), PType.Bool, IndexedSeq.empty, true)""") shouldBe
      false
    typeChecks("""new ValueId(Const(1, PType.Int32).id)""") shouldBe false
  }

  /** Every change of `x` has its own id, and `x` built again has the same */
  private def differ[A <: Identified & Product](x: => A, changes: (String, A)*): Unit =
    x.id shouldBe x.id
    (x eq x) shouldBe false
    val ids = changes.map(_._2.id) :+ x.id
    ids.distinct.size shouldBe ids.size
    (x.productElementNames.toSet -- changes.map(_._1)) shouldBe Set.empty

  test("change the id of calls, sort keys, and frames with each field") {
    val a = col(PType.Int64)
    val b = col(PType.Int64, second = true)
    val p = col(PType.Bool)

    def frame = FrameSpec(rows = true, Some(-1L), Some(0L))
    differ(
      frame,
      "rows"  -> frame.copy(rows = false),
      "start" -> frame.copy(start = None),
      "start" -> frame.copy(start = Some(0L)),
      "start" -> FrameSpec(rows = true, Some(0L), Some(-1L)),
      "end"   -> frame.copy(end = None)
    )

    def key = SortKey(col(PType.Int64), ascending = true, nullsFirst = false)
    differ(
      key,
      "expr"       -> key.copy(expr = b),
      "ascending"  -> key.copy(ascending = false),
      "nullsFirst" -> key.copy(nullsFirst = true)
    )

    def window = WindowCall(
      "lag",
      Seq(col(PType.Int64)),
      Seq(b),
      Seq(key),
      Some(frame),
      ignoreNulls = false,
      PType.Int64
    )
    differ(
      window,
      "name" -> window.copy(name = "lead"),
      "args" -> window.copy(args = Seq(b)),
      // The same expressions, split in another way
      "args"        -> window.copy(args = Seq(a, b), partitionBy = Nil),
      "partitionBy" -> window.copy(partitionBy = Seq(a)),
      "partitionBy" -> window.copy(partitionBy = Nil),
      "orderBy"     -> window.copy(orderBy = Seq(key.copy(ascending = false))),
      "orderBy"     -> window.copy(orderBy = Seq(key, key)),
      "orderBy"     -> window.copy(partitionBy = Seq(b, a), orderBy = Nil),
      "frame"       -> window.copy(frame = None),
      "frame"       -> window.copy(frame = Some(frame.copy(rows = false))),
      "ignoreNulls" -> window.copy(ignoreNulls = true),
      "ptype"       -> window.copy(ptype = PType.Int32)
    )

    val order = Seq(SortDir(ascending = true, nullsFirst = false))
    def agg   = AggCall("sum", Seq(col(PType.Int64)), distinct = false, None, PType.Int64)
    differ(
      agg,
      "name"     -> agg.copy(name = "min"),
      "args"     -> agg.copy(args = Seq(b)),
      "args"     -> agg.copy(args = Seq(a, p)),
      "distinct" -> agg.copy(distinct = true),
      "filter"   -> agg.copy(filter = Some(p)),
      "filter"   -> agg.copy(filter = Some(NotExpr(p))),
      "ptype"    -> agg.copy(ptype = PType.Float64),
      "order"    -> agg.copy(order = order),
      "order"    -> agg.copy(order = Seq(SortDir(ascending = false, nullsFirst = false))),
      "order"    -> agg.copy(order = Seq(SortDir(ascending = true, nullsFirst = true))),
      // Ways to evaluate, with the id of the call itself
      "dictionaryFilter" -> agg.copy(name = "x1"),
      "routedFilter"     -> agg.copy(name = "x2"),
      "byteMinMax"       -> agg.copy(name = "x3")
    )
    agg.copy(dictionaryFilter = true).id shouldBe agg.id
    agg.copy(routedFilter = true).id shouldBe agg.id
    agg.copy(byteMinMax = true).id shouldBe agg.id
    // An expression and a call never have one id
    Seq(a.id, key.id, window.id, agg.id, frame.id).distinct.size shouldBe 5
  }

  test("match equal deterministic expressions only, for passes that compare with ==") {
    val random = ScalarFunctions.lookup("random", Nil).get
    val r      = Compare(CmpOp.Lt, random, Const(0.5, PType.Float64))
    VExpr.equal(r, r) shouldBe false
    VExpr.equal(CastExpr(r, PType.Str), CastExpr(r, PType.Str)) shouldBe false
    val c = Compare(CmpOp.Lt, col(PType.Float64), Const(0.5, PType.Float64))
    VExpr.equal(c, Compare(CmpOp.Lt, col(PType.Float64), Const(0.5, PType.Float64))) shouldBe true
    // A closure over subquery rows equals only itself, as `==` compares it by reference
    def lambda = RowFn(
      "list_transform",
      Seq(col(PType.AnyT)),
      PType.AnyT,
      KeyedFn.ofLambda("y", isVolatile = false, readsContext = true)(a => a(0))
    )
    val l = lambda
    VExpr.equal(l, l) shouldBe true
    VExpr.equal(l, lambda) shouldBe false
  }

  test("have no value id for volatile expressions and what holds them") {
    def random                = ScalarFunctions.lookup("random", Nil).get
    def lambda(rows: Boolean) = RowFn(
      "list_transform",
      Seq(col(PType.AnyT)),
      PType.AnyT,
      KeyedFn.ofLambda("y", isVolatile = !rows, readsContext = rows)(a => a(0))
    )
    for e <- Seq[VExpr](random, lambda(false), lambda(true), Materialized(batch.column(0))) do
      val holders = Seq[VExpr](
        e,
        CastExpr(e, PType.Str),
        Coalesce(Seq(col(PType.Str), CastExpr(e, PType.Str)), PType.Str),
        CaseWhen(Seq((Compare(CmpOp.Lt, e, e), e)), None, e.ptype),
        IsNullExpr(e, negate = false)
      )
      holders.map(ValueId.of) shouldBe holders.map(_ => None)
      val call = AggCall("count", Seq(e), distinct = false, None, PType.Int64)
      ValueId.of(call) shouldBe None
      ValueId.of(call.copy(args = Nil, filter = Some(IsNullExpr(e, false)))) shouldBe None
      ValueId.of(SortKey(e, true, false)) shouldBe None
      val w = WindowCall("rank", Nil, Nil, Seq(SortKey(e, true, false)), None, false, PType.Int64)
      ValueId.of(w) shouldBe None
    // A user-defined function may give another value each time, unless it's declared deterministic
    def userFunction(deterministic: Boolean) = UserFunctionExpr(
      UserFunction.scalar("f", Nil, "long", deterministic)((_, _) => fail("Not evaluated")),
      Nil,
      PType.Int64
    )
    ValueId.of(userFunction(false)) shouldBe None
    ValueId.of(userFunction(true)) shouldNotBe None
    // Every volatile function that the registry lists
    ScalarFunctions
      .volatileFunctions
      .foreach { n =>
        ScalarFunctions
          .lookup(n, Nil)
          .foreach { e =>
            (n -> ValueId.of(e)) shouldBe (n -> None)
          }
      }
    // The binder finds a volatile call of its first pass in its second
    random.id shouldBe random.id
    // A lambda whose body isn't bound yet equals only itself
    for rows <- Seq(false, true) do
      val l = lambda(rows)
      l.withArgs(l.args).id shouldBe l.id
      (lambda(rows).id == l.id) shouldBe false
    val x = col(PType.Str)
    ValueId.of(x) shouldBe ValueId.of(ColRef(0, PType.Str, "another name"))
    ValueId.of(x) == ValueId.of(col(PType.Str, second = true)) shouldBe false
  }

  test("tell near misses apart, and match what is built again") {
    val disagreements    = IdDisagreements()
    val perKind          = collection.mutable.Map.empty[String, Int].withDefaultValue(0)
    val perKindDiffering = collection.mutable.Map.empty[String, Int].withDefaultValue(0)
    val classes          = collection.mutable.Set.empty[String]
    val errors           = Seq.newBuilder[String]
    var pairs            = 0
    var differing        = 0
    var rebuilt          = 0
    // Of every expression and near miss with one id, the values
    val valuesOf = collection.mutable.HashMap.empty[ExprId, (VExpr, Option[String])]

    def record(e: VExpr): Option[String] =
      val v = values(e)
      valuesOf.get(e.id) match
        // A deferred failure may depend on how the expression is evaluated
        case Some((x, w)) if v != w =>
          errors += s"one id, other values: ${x} ${w} / ${e} ${v}"
        case Some(_) =>
        case None    =>
          valuesOf(e.id) = (e, v)
      v

    for
      t    <- types
      seed <-
        // Most classes are conditions
        if t == PType.Bool then
          0 until 300
        else
          0 until 40
    do
      def build = generate(t, 1 + seed % 2, Random(seed * 31L + types.indexOf(t)))
      val e     = build
      val again = build
      rebuilt += 1
      if e.id != again.id || e.id.hashCode != again.id.hashCode then
        errors += s"built again, other id: ${e}"
      disagreements.add(e, again)
      val v = record(e)
      nearMisses(e).foreach { c =>
        pairs += 1
        perKind(c.field) += 1
        classes += c.field.takeWhile(_ != '.')
        val same = c.expr.id == e.id
        if same != excluded.contains(c.field) then
          errors += s"${c.field}: id equal is ${same}: ${e} / ${c.expr}"
        disagreements.add(e, c.expr)
        val w = record(c.expr)
        if v.isDefined && w.isDefined && v != w then
          differing += 1
          perKindDiffering(c.field) += 1
      }
    end for
    info(
      s"${pairs} near misses of ${rebuilt} expressions compared (${differing} with other values)"
    )
    info(s"${valuesOf.size} ids evaluated")
    info(
      perKind
        .toSeq
        .sorted
        .map((f, n) => s"${f} ${n} (${perKindDiffering(f)})")
        .mkString("pairs per changed field (with other values): ", ", ", "")
    )
    disagreements.summary.foreach(s => info(s))
    errors.result().distinct.take(5) shouldBe Nil
    disagreements.failures.take(5) shouldBe Nil
    // The test fails when it compares less
    (rebuilt >= 360) shouldBe true
    (pairs >= 5000) shouldBe true
    (differing >= 1500) shouldBe true
    (valuesOf.size >= 5000) shouldBe true
    perKind.filter(_._2 < 10).keySet shouldBe Set.empty
    // An excluded field never changes the value
    perKindDiffering.keySet.filter(excluded.contains) shouldBe Set.empty
    // Near misses of every class the generator builds
    val built =
      oneOfEach.map(_.getClass.getSimpleName).toSet --
        Set(
          "Materialized",
          "SharedRef",
          "FusedDecimalMul",
          "FusedArith",
          "CompiledExpr",
          "TempRef",
          "CompiledOutput",
          "TempColumn",
          "PerDictEntry",
          "PerSharedDictEntry",
          "InKeyBloom",
          "UserFunctionExpr"
        )
    (built -- classes) shouldBe Set.empty
  }

  test("fail on a disagreement that no listed difference explains in full") {
    class SameId(e: VExpr, as: VExpr) extends VExpr:
      def ptype: PType        = e.ptype
      def eval(b: Batch): Vec = e.eval(b)
      def display: String     = e.display
      def id: ExprId          = as.id
    val d = IdDisagreements()
    d.add(col(PType.Str), col(PType.Str, second = true))
    d.add(ColRef(0, PType.Str, "a"), ColRef(0, PType.Str, "b"))
    d.failures shouldBe Nil
    d.add(col(PType.Str), SameId(col(PType.Int64), col(PType.Str)))
    d.failures.isEmpty shouldBe false
    // A closure of its own doesn't explain another type
    def f(t: PType) = Coalesce(Seq(RowFn("f", Nil, t, _ => null)), t)
    IdDisagreements.explains(f(PType.Str), f(PType.Str)) shouldBe true
    IdDisagreements.explains(f(PType.Str), f(PType.Int64)) shouldBe false
  }

  test("tell the calls of every registered function with other constants apart") {
    // Functions without a value per call, or whose results grow with their arguments
    val skipped =
      Set("random", "uuid", "now", "repeat", "lpad", "rpad", "space", "factorial") ++
        Set("range", "generate_series", "sequence", "list_resize", "array_resize") ++
        ScalarFunctions.volatileFunctions
    val columns = Seq(
      PType.Str,
      PType.Date,
      PType.Timestamp,
      PType.Int64,
      PType.Float64,
      PType.AnyT
    ).map(col(_))
    val constants: Seq[Any] =
      if isNative then
        Seq("year", "i", "desc", 0L, 1L, true)
      else
        Seq("year", "month", "i", "g", "%Y", "%m", "desc", "asc", 0L, 1L, 2L, true, false)
    def constOf(v: Any): Const =
      v match
        case s: String =>
          Const(s, PType.Str)
        case l: Long =>
          Const(l, PType.Int64)
        case other =>
          Const(other, PType.Bool)

    def bind(name: String, args: Seq[VExpr]): Option[VExpr] =
      try
        ScalarFunctions.lookup(name, args)
      catch
        case _: Throwable =>
          None

    def isNow(e: VExpr): Boolean =
      e match
        case Const(_, PType.TimestampTz) =>
          true
        case _ =>
          false

    val errors    = Seq.newBuilder[String]
    val bound     = collection.mutable.Set.empty[String]
    var calls     = 0
    var pairs     = 0
    var differing = 0
    for
      name  <- ScalarFunctions.names.toSeq.sorted
      arity <- 0 to 3
      a     <- columns.indices
      b     <-
        if arity == 3 && !isNative then
          Seq(0, 3, 5)
        else
          Seq(0)
      pos <- -1 until arity
      if arity > 0 || a == 0
    do
      def args(c: Option[Any]): Seq[VExpr] =
        val others = Iterator(columns(a), columns(b), columns(0))
        (0 until arity).map { i =>
          c match
            case Some(v) if i == pos =>
              constOf(v)
            case _ =>
              others.next()
        }
      val choices =
        if pos < 0 then
          Seq(None)
        else
          constants.map(Some(_))
      val es = choices.flatMap(c => bind(name, args(c)).map(c -> _))
      es.foreach { (c, e) =>
        calls += 1
        bound += name
        // Bound twice, as the binder does
        bind(name, args(c)) match
          case Some(e2) if e2.id == e.id && e2.id.hashCode == e.id.hashCode =>
          // Reads the clock each time it's bound here. The planner gives a query one time
          case Some(Const(_, PType.TimestampTz)) if name == "now" && isNow(e) =>
          case other                                                          =>
            errors += s"bound twice, other id: ${e} / ${other}"
      }
      if !skipped(name) then
        val vs = es.map((_, e) => e -> values(e))
        for
          i <- vs.indices
          j <- 0 until i
        do
          pairs += 1
          if vs(i)._2 != vs(j)._2 then
            if vs(i)._2.isDefined && vs(j)._2.isDefined then
              differing += 1
            if vs(i)._1.id == vs(j)._1.id then
              errors += s"one id, other values: ${vs(i)._1} / ${vs(j)._1}"
    end for
    val unbound = ScalarFunctions.names.toSeq.sorted.filterNot(bound)
    info(
      s"${calls} calls of ${bound.size} functions bound twice; not bound: ${unbound.mkString(", ")}"
    )
    info(s"${pairs} pairs of calls with other constants compared (${differing} with other values)")
    errors.result().distinct.take(5) shouldBe Nil
    (unbound.size <= 10) shouldBe true
    val minDiffering =
      if isNative then
        500
      else
        2000
    (differing >= minDiffering) shouldBe true
  }

end ExprIdTest
