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

import wvlet.lang.engine.exec.*
import wvlet.lang.engine.plan.VExprs
import wvlet.lang.engine.runtime.CommonSubexpressions
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import scala.collection.mutable
import scala.util.Random

/**
  * `compiled_exprs`: random trees of every instruction the compiler covers evaluate as their
  * kernels do, with the same values, NULLs, and errors, at batch sizes around the chunk size
  */
class CompiledExprTest extends UniTest with ExprOutcomes:
  private val numeric = IndexedSeq(PType.Int32, PType.Int64, PType.Float64)
  private val sizes   = Seq(0, 1, 1023, 1024, 1025, 3000)

  // Columns: two of each numeric type (plain, then with edge values), two BOOLEANs, and one string
  // of numbers and words, which a cast to a number fails on
  private def colOf(t: PType, edge: Boolean): Int =
    t match
      case PType.Bool =>
        6 + (
          if edge then
            1
          else
            0
        )
      case PType.Str =>
        8
      case _ =>
        numeric.indexOf(t) * 2 + (
          if edge then
            1
          else
            0
        )

  // Small values without zero, so that most divisions succeed
  private def nonZero(rnd: Random): Int = (rnd.nextInt(20) + 1) * (rnd.nextInt(2) * 2 - 1)

  private def nullsOf(n: Int, rnd: Random): Array[Boolean] =
    if rnd.nextBoolean() then
      Array.fill(n)(rnd.nextInt(7) == 0)
    else
      null

  // NULL slots hold 0, which divides by zero unless the NULL is skipped
  private def column(t: PType, edge: Boolean, n: Int, rnd: Random): Vec =
    val nulls                 = nullsOf(n, rnd)
    def zero(i: Int): Boolean = nulls != null && nulls(i)
    t match
      case PType.Int32 =>
        val edges = Array(Int.MinValue, Int.MaxValue, 0, -1, 1, 46341)
        IntVec(
          PType.Int32,
          Array.tabulate(n)(i =>
            if zero(i) then
              0
            else if edge && rnd.nextInt(300) == 0 then
              edges(rnd.nextInt(edges.length))
            else
              nonZero(rnd)
          ),
          nulls
        )
      case PType.Int64 =>
        val edges = Array(Long.MinValue, Long.MaxValue, 0L, -1L, 3037000500L)
        LongVec(
          PType.Int64,
          Array.tabulate(n)(i =>
            if zero(i) then
              0L
            else if edge && rnd.nextInt(300) == 0 then
              edges(rnd.nextInt(edges.length))
            else
              nonZero(rnd).toLong
          ),
          nulls
        )
      case PType.Float64 =>
        val edges = Array(Double.NaN, Double.PositiveInfinity, -0.0, 0.0, 3e9, -3e19, 2.5, -2.5)
        DoubleVec(
          Array.tabulate(n)(i =>
            if zero(i) then
              0.0
            else if edge && rnd.nextInt(200) == 0 then
              edges(rnd.nextInt(edges.length))
            else
              (rnd.nextInt(401) - 200) / 8.0
          ),
          nulls
        )
      case PType.Bool =>
        BoolVec(Array.fill(n)(rnd.nextBoolean()), nulls)
      case _ =>
        StrVec(
          Array.tabulate(n)(i =>
            if zero(i) then
              null
            else if rnd.nextInt(3) == 0 then
              "x"
            else
              (rnd.nextInt(41) - 20).toString
          ),
          nulls
        )
    end match

  end column

  // Text of every shape a byte register meets: empty, ASCII, digits for casts (one past INTEGER),
  // multi-byte chars, surrogate pairs, and hex digits for CASE tables
  private val texts = IndexedSeq(
    "",
    "a",
    "abc",
    "hello world",
    "12",
    "-7",
    "007",
    "+3",
    "99999999999",
    "x",
    "é",
    "日本語",
    "a😀b",
    "😀",
    "Ünïcödé",
    " a b ",
    "\u3000x\u00a0",
    " Straße",
    "İı é ",
    "0",
    "9",
    "a",
    "f",
    "g",
    "1f"
  )

  private val hexChars = IndexedSeq("0", "1", "2", "7", "9", "a", "c", "f", "g", "", "é", "10")

  private val replaced = IndexedSeq("a", " ", "é", "😀", "b ", "", "Ü")

  private val likePatterns = IndexedSeq("a%", "%é%", "%b", "日本%", "%", "a😀b", "%a%b%", "", "a_")

  private def pick(pool: IndexedSeq[String], rnd: Random): String = pool(rnd.nextInt(pool.size))

  // Text columns held as Strings (9), as UTF-8 bytes (10; a gathered view half of the time), as
  // dictionary entries (11), and hex digits as Strings (12); binary values (13)
  private def textColumns(n: Int, rnd: Random): Seq[Vec] =
    def values(pool: IndexedSeq[String]): (Array[String], Array[Boolean]) =
      val nulls = nullsOf(n, rnd)
      (
        Array.tabulate(n)(i =>
          if nulls != null && nulls(i) then
            null
          else
            pick(pool, rnd)
        ),
        nulls
      )
    val (plain, plainNulls) = values(texts)
    val (bytes, byteNulls)  = values(texts)
    val (hex, hexNulls)     = values(hexChars)
    val (bins, binNulls)    = values(texts)
    val utf8                = bytes.map(s =>
      if s == null then
        Array.emptyByteArray
      else
        s.getBytes(java.nio.charset.StandardCharsets.UTF_8)
    )
    val offsets = utf8.scanLeft(0)(_ + _.length)
    val held    = StrVec.ofBytes(
      utf8.flatten,
      offsets,
      byteNulls,
      n,
      ascii = bytes.forall(s => s == null || s.forall(_ < 0x80))
    )
    val byteCol =
      if rnd.nextBoolean() && n > 0 then
        held.gather(Array.tabulate(n)(i => rnd.nextInt(n)), n)
      else
        held
    val entries   = texts.toArray
    val codes     = Array.fill(n)(rnd.nextInt(entries.length))
    val dictNulls = nullsOf(n, rnd)
    if dictNulls != null then
      codes
        .indices
        .foreach(i =>
          if dictNulls(i) then
            codes(i) = -1
        )
    Seq(
      StrVec(plain, plainNulls),
      byteCol,
      StrVec.ofEntries(entries, codes, dictNulls, n),
      StrVec(hex, hexNulls),
      ObjVec(
        PType.BinaryT,
        bins.map(s =>
          if s == null then
            null
          else
            Blob.utf8(s)
        ),
        binNulls
      )
    )

  end textColumns

  private def batch(n: Int, seed: Int): Batch =
    val rnd  = Random(seed)
    val cols =
      numeric.flatMap(t => Seq(column(t, false, n, rnd), column(t, true, n, rnd))) ++
        Seq(column(PType.Bool, false, n, rnd), column(PType.Bool, false, n, rnd)) ++
        Seq(column(PType.Str, false, n, rnd)) ++ textColumns(n, rnd) ++ temporalColumns(n, rnd)
    Batch(cols.toArray, n)

  // DATEs (14), TIMESTAMPs (15), and TIMESTAMPTZs (16): before and after 1970, leap days, and
  // edges whose microseconds overflow, as the kernels' do
  private def temporalColumns(n: Int, rnd: Random): Seq[Vec] =
    val dayEdges = Array(Int.MinValue, Int.MaxValue, -1, 0, 59, 11016, -719468, 2932896)
    val days     =
      Array.tabulate(n)(_ =>
        if rnd.nextInt(100) == 0 then
          dayEdges(rnd.nextInt(dayEdges.length))
        else
          rnd.nextInt(80000) - 30000
      )
    def micros(): Array[Long] =
      Array.tabulate(n)(_ =>
        rnd.nextInt(200) match
          case 0 =>
            Long.MinValue
          case 1 =>
            Long.MaxValue
          case 2 =>
            -1L
          case _ => (rnd.nextLong() % (4000L * 365 * 86400L * 1000000L))
      )
    Seq(
      IntVec(PType.Date, days, nullsOf(n, rnd)),
      LongVec(PType.Timestamp, micros(), nullsOf(n, rnd)),
      LongVec(PType.TimestampTz, micros(), nullsOf(n, rnd))
    )

  private val partNames = IndexedSeq(
    "year",
    "month",
    "day",
    "hour",
    "minute",
    "second",
    "quarter",
    "dayofweek",
    "dayofyear",
    "week",
    "dayofmonth",
    "isodow",
    "weekofyear"
  )

  private val datePartNames =
    partNames ++ IndexedSeq("y", "mon", "dow", "doy", "ms", "us", "millisecond", "microseconds")

  // A date part of a DATE, TIMESTAMP, or TIMESTAMPTZ column, as a function, date_part, or EXTRACT
  private def datePartOf(rnd: Random): VExpr =
    val (k, t) =
      Seq((14, PType.Date), (15, PType.Timestamp), (16, PType.TimestampTz))(rnd.nextInt(3))
    val x = ColRef(k, t, s"c${k}")
    rnd.nextInt(3) match
      case 0 =>
        call(pick(partNames, rnd), x)
      case 1 =>
        call("date_part", Const(pick(datePartNames, rnd), PType.Str), x)
      case _ =>
        val field = pick(
          IndexedSeq("year", "quarter", "month", "week", "day", "hour", "minute"),
          rnd
        )
        RowFns(s"extract_${field}", Seq(x), PType.Int64)("extract", field, t, field == "year")

  private def call(name: String, args: VExpr*): VExpr = ScalarFunctions.lookup(name, args).get

  private def textRef(rnd: Random): VExpr =
    val k = 9 + rnd.nextInt(4)
    ColRef(k, PType.Str, s"c${k}")

  private def textLeaf(rnd: Random): VExpr =
    rnd.nextInt(8) match
      case 0 =>
        Const(null, PType.Str)
      case 1 | 2 =>
        Const(pick(texts, rnd), PType.Str)
      case _ =>
        textRef(rnd)

  private def binaryLeaf(rnd: Random): VExpr =
    rnd.nextInt(6) match
      case 0 =>
        Const(null, PType.BinaryT)
      case 1 =>
        Const(Blob.utf8(pick(texts, rnd)), PType.BinaryT)
      case _ =>
        ColRef(13, PType.BinaryT, "c13")

  private def bound(rnd: Random): VExpr = Const(rnd.nextInt(9) - 3L, PType.Int64)

  // A random text tree
  private def textTree(depth: Int, rnd: Random): VExpr =
    if depth == 0 then
      textLeaf(rnd)
    else
      def sub(): VExpr = textTree(depth - 1, rnd)
      rnd.nextInt(15) match
        case 0 =>
          textLeaf(rnd)
        case 1 | 2 =>
          if rnd.nextInt(4) == 0 then
            call("substring", sub(), bound(rnd))
          else
            call("substring", sub(), bound(rnd), Const(rnd.nextInt(5).toLong, PType.Int64))
        case 3 =>
          val (l, r) = (sub(), sub())
          RowFns("string_concat", Seq(l, r), PType.Str, nullSafe = true)(
            "concat_strings",
            Seq(l.ptype, r.ptype)
          )
        case 4 =>
          call("concat", sub(), Const("-", PType.Str), sub())
        case 5 =>
          call("||", sub(), sub())
        case 6 =>
          CastExpr(tree(numeric(rnd.nextInt(2)), depth - 1, rnd), PType.Str)
        case 7 =>
          call(Seq("sha256", "md5", "sha1")(rnd.nextInt(3)), sub())
        case 8 =>
          call("md5", binaryTree(depth - 1, rnd))
        case 9 =>
          caseWhen(PType.Str, depth, rnd)
        case 10 =>
          textSwitch(PType.Str, depth, rnd)
        case 11 =>
          call(Seq("lower", "upper")(rnd.nextInt(2)), sub())
        case 12 =>
          call(Seq("trim", "ltrim", "rtrim")(rnd.nextInt(3)), sub())
        case 13 =>
          call("replace", sub(), Const(pick(replaced, rnd), PType.Str), textLeaf(rnd))
        case _ =>
          Coalesce(Seq.fill(2 + rnd.nextInt(2))(sub()), PType.Str)
      end match

  // A random binary tree
  private def binaryTree(depth: Int, rnd: Random): VExpr =
    if depth == 0 then
      binaryLeaf(rnd)
    else
      rnd.nextInt(6) match
        case 0 =>
          binaryLeaf(rnd)
        case 1 | 2 =>
          call("to_utf8", textTree(depth - 1, rnd))
        case 3 =>
          call(Seq("sha256_binary", "md5_binary")(rnd.nextInt(2)), binaryTree(depth - 1, rnd))
        case 4 =>
          call("substring", binaryTree(depth - 1, rnd), bound(rnd), Const(8L, PType.Int64))
        case _ =>
          caseWhen(PType.BinaryT, depth, rnd)

  // A random tree reading text or binary values, of numeric or BOOLEAN type t
  private def overText(t: PType, depth: Int, rnd: Random): VExpr =
    t match
      case PType.Bool =>
        rnd.nextInt(5) match
          case 0 =>
            val r =
              if rnd.nextBoolean() then
                Const(pick(texts, rnd), PType.Str)
              else
                textTree(depth - 1, rnd)
            Compare(Seq(CmpOp.Eq, CmpOp.Ne)(rnd.nextInt(2)), textTree(depth - 1, rnd), r)
          case 1 =>
            InList(
              textTree(depth - 1, rnd),
              Seq.fill(rnd.nextInt(4))(pick(texts, rnd)).toSet,
              hasNullValue = rnd.nextInt(4) == 0,
              negate = rnd.nextBoolean()
            )
          case 2 =>
            LikeExpr(textTree(depth - 1, rnd), pick(likePatterns, rnd), negate = rnd.nextBoolean())
          case 3 =>
            val prefix =
              if rnd.nextBoolean() then
                textLeaf(rnd)
              else
                textTree(depth - 1, rnd)
            call("starts_with", textTree(depth - 1, rnd), prefix)
          case _ =>
            textSwitch(t, depth, rnd)
      case PType.Float64 =>
        textSwitch(t, depth, rnd)
      case _ =>
        rnd.nextInt(5) match
          case 0 =>
            CastExpr(textTree(depth - 1, rnd), t, tryCast = rnd.nextInt(4) == 0)
          case 3 if t == PType.Int64 =>
            Arith(ArithOp.Add, datePartOf(rnd), tree(t, depth - 1, rnd), t)
          case 2 if t == PType.Int64 =>
            if rnd.nextBoolean() then
              call("length", textTree(depth - 1, rnd))
            else
              call("length", binaryTree(depth - 1, rnd))
          case 1 if t == PType.Int64 =>
            val h = binaryTree(depth - 1, rnd)
            call(
              "xor",
              call(
                "from_big_endian_64",
                call("substring", h, Const(1L, PType.Int64), Const(8L, PType.Int64))
              ),
              call("from_big_endian_64", call("substring", h, bound(rnd), Const(8L, PType.Int64)))
            )
          case _ =>
            textSwitch(t, depth, rnd)

  private def ref(t: PType, rnd: Random): VExpr =
    val k = colOf(t, rnd.nextBoolean())
    ColRef(k, t, s"c${k}")

  private def leaf(t: PType, rnd: Random): VExpr =
    rnd.nextInt(10) match
      case 0 =>
        Const(null, t)
      case 1 | 2 =>
        t match
          case PType.Int32 =>
            Const(rnd.nextInt(9) - 2, t)
          case PType.Int64 =>
            Const(rnd.nextLong(9) - 2, t)
          case PType.Float64 =>
            Const((rnd.nextInt(17) - 4) / 2.0, t)
          case _ =>
            Const(rnd.nextBoolean(), t)
      case 3 if t != PType.Bool =>
        // A leaf the compiler doesn't cover, which fails on the words
        CastExpr(ref(PType.Str, rnd), t)
      case _ =>
        ref(t, rnd)

  // A type whose values cast to t as CASE and COALESCE cast their branches
  private def branchType(t: PType, rnd: Random): PType =
    t match
      case PType.Int64 if rnd.nextBoolean() =>
        PType.Int32
      case PType.Float64 if rnd.nextInt(3) == 0 =>
        numeric(rnd.nextInt(2))
      case other =>
        other

  // A random tree of type t
  private def tree(t: PType, depth: Int, rnd: Random): VExpr =
    if t == PType.Str then
      textTree(depth, rnd)
    else if t == PType.BinaryT then
      binaryTree(depth, rnd)
    else if depth == 0 then
      leaf(t, rnd)
    else
      def sub(u: PType): VExpr = tree(u, depth - 1, rnd)
      rnd.nextInt(16) match
        case 0 =>
          leaf(t, rnd)
        case 14 | 15 =>
          overText(t, depth, rnd)
        case 1 =>
          caseWhen(t, depth, rnd)
        case 2 =>
          switchCase(t, depth, rnd)
        case 3 =>
          Coalesce(Seq.fill(2 + rnd.nextInt(2))(sub(branchType(t, rnd))), t)
        case _ if t == PType.Bool =>
          rnd.nextInt(6) match
            case 0 =>
              AndExpr(sub(PType.Bool), sub(PType.Bool))
            case 1 =>
              OrExpr(sub(PType.Bool), sub(PType.Bool))
            case 2 =>
              NotExpr(sub(PType.Bool))
            case 3 =>
              IsNullExpr(sub(numeric(rnd.nextInt(3))), negate = rnd.nextBoolean())
            case _ =>
              val u = numeric(rnd.nextInt(3))
              Compare(CmpOp.values(rnd.nextInt(CmpOp.values.length)), sub(u), sub(u))
        case 4 =>
          Negate(sub(t))
        case 5 =>
          CastExpr(sub(numeric(rnd.nextInt(3))), t, tryCast = rnd.nextInt(4) == 0)
        case _ =>
          val op     = ArithOp.values(rnd.nextInt(ArithOp.values.length))
          val (l, r) =
            t match
              case PType.Float64 =>
                (numeric(rnd.nextInt(3)), numeric(rnd.nextInt(3)))
              case PType.Int64 =>
                (numeric(rnd.nextInt(2)), numeric(rnd.nextInt(2)))
              case _ =>
                (PType.Int32, PType.Int32)
          Arith(op, sub(l), sub(r), t)
      end match

  private def caseWhen(t: PType, depth: Int, rnd: Random): VExpr =
    val whens =
      Seq.fill(1 + rnd.nextInt(3))(
        (tree(PType.Bool, depth - 1, rnd), tree(branchType(t, rnd), depth - 1, rnd))
      )
    val elseExpr =
      if rnd.nextBoolean() then
        Some(tree(branchType(t, rnd), depth - 1, rnd))
      else
        None
    CaseWhen(whens, elseExpr, t, lookup = rnd.nextBoolean())

  // CASE x WHEN c1 ... over an integer x: a table of near or of far-apart constants
  private def switchCase(t: PType, depth: Int, rnd: Random): VExpr =
    val u      = numeric(rnd.nextInt(2))
    val x      = tree(u, depth - 1, rnd)
    val far    = rnd.nextInt(4) == 0
    val consts =
      Seq.fill(3 + rnd.nextInt(4)) {
        val c =
          if far then
            rnd.nextLong(1L << 40) - (1L << 39)
          else
            rnd.nextInt(11) - 5L
        if u == PType.Int32 then
          Const(c.toInt, u)
        else
          Const(c, u)
      }
    // Constant branches half of the time, which read their values from the table
    def value(): VExpr =
      if rnd.nextBoolean() then
        t match
          case _ if rnd.nextInt(6) == 0 =>
            Const(null, t)
          case PType.Int32 =>
            Const(rnd.nextInt(5), t)
          case PType.Int64 =>
            Const(rnd.nextInt(5).toLong, t)
          case PType.Float64 =>
            Const(rnd.nextInt(5) / 2.0, t)
          case _ =>
            Const(rnd.nextBoolean(), t)
      else
        tree(branchType(t, rnd), depth - 1, rnd)
    val whens = consts.map { c =>
      val cond =
        if rnd.nextBoolean() then
          Compare(CmpOp.Eq, x, c)
        else
          Compare(CmpOp.Eq, c, x)
      (cond, value())
    }
    val elseExpr =
      if rnd.nextBoolean() then
        Some(value())
      else
        None
    CaseWhen(whens, elseExpr, t, lookup = rnd.nextBoolean())

  end switchCase

  // CASE x WHEN 'c1' ... over a text x: single ASCII chars (a table by byte) or any text (hashed)
  private def textSwitch(t: PType, depth: Int, rnd: Random): VExpr =
    val x    = textTree(depth - 1, rnd)
    val pool =
      if rnd.nextBoolean() then
        hexChars
      else
        texts
    val consts         = Seq.fill(3 + rnd.nextInt(5))(Const(pick(pool, rnd), PType.Str))
    def value(): VExpr =
      if rnd.nextBoolean() then
        t match
          case _ if rnd.nextInt(6) == 0 =>
            Const(null, t)
          case PType.Int32 =>
            Const(rnd.nextInt(16), t)
          case PType.Int64 =>
            Const(rnd.nextInt(16).toLong, t)
          case PType.Float64 =>
            Const(rnd.nextInt(5) / 2.0, t)
          case PType.Str =>
            Const(pick(texts, rnd), t)
          case _ =>
            Const(rnd.nextBoolean(), t)
      else
        tree(branchType(t, rnd), depth - 1, rnd)
    val whens    = consts.map(c => (Compare(CmpOp.Eq, x, c), value()))
    val elseExpr =
      if rnd.nextBoolean() then
        Some(value())
      else
        None
    CaseWhen(whens, elseExpr, t, lookup = rnd.nextBoolean())

  end textSwitch

  // Whether a compiled operator of `e` computes text or binary values
  private def readsBytes(e: VExpr): Boolean =
    CompiledExpr.isOp(e) && (
      e.ptype == PType.Str || e.ptype == PType.BinaryT ||
        e.children.exists(c => c.ptype == PType.Str || c.ptype == PType.BinaryT)
    ) || e.children.exists(readsBytes)

  // The first row in which two outcomes differ, or the outcomes when either is an error
  private def difference(a: Outcome, b: Outcome): String =
    (a, b) match
      case (Right(x), Right(y)) =>
        val i = x.indices.find(i => x(i) != y(i)).getOrElse(-1)
        s"row ${i}: ${x.lift(i)} compiled, ${y.lift(i)} by the kernels"
      case _ =>
        s"${a.left.toOption.getOrElse("rows")} compiled, ${b
            .left
            .toOption
            .getOrElse("rows")} by the kernels"

  test("evaluate random trees as their kernels do, with the same values, NULLs, and errors") {
    val types    = numeric ++ Seq(PType.Bool, PType.Str, PType.BinaryT)
    var compiled = 0
    var direct   = 0
    var ok       = 0
    // Of the batches of trees that compute text or binary values in byte registers
    var byteOk     = 0
    var byteDirect = 0
    val seed0      = sys.env.get("COMPILED_EXPR_SEED").map(_.toInt).getOrElse(17)
    val rnd0       = Random(seed0)
    (0 until sys.env.get("COMPILED_EXPR_TREES").map(_.toInt).getOrElse(900)).foreach { k =>
      val rnd = rnd0
      val t   = types(k % types.size)
      val e   = tree(t, 2 + rnd.nextInt(3), rnd)
      CompiledExpr.rewrite(e) match
        case c: CompiledExpr =>
          compiled += 1
          c.display shouldBe e.display
          c.id shouldBe e.id
          sizes.foreach { n =>
            val b = batch(n, k * 7 + n)
            val o = outcome(CompiledExpr(c.tree), b)
            if !same(o, outcome(e, b)) then
              fail(s"${e.display} over ${n} rows: ${difference(o, outcome(e, b))}")
            if o.isRight && n > 0 then
              ok += 1
              // Without falling back to the kernels
              val d = CompiledExpr.compile(c.tree).eval(b) != null
              if d then
                direct += 1
              if readsBytes(c.tree) then
                byteOk += 1
                if d then
                  byteDirect += 1
          }
        case _ =>
    }
    debug(
      s"compiled ${compiled}, succeeded ${ok}, of which without fallback ${direct}; " +
        s"over bytes ${byteOk}, without fallback ${byteDirect}"
    )
    (byteOk >= 300) shouldBe true
    (byteDirect * 2 >= byteOk) shouldBe true
    (compiled >= 400) shouldBe true
    (ok >= 600) shouldBe true
    (direct * 2 >= ok) shouldBe true
  }

  // The operator subtrees of `e` in an operator's operand position, which a temporary can take
  private def operands(e: VExpr): Seq[VExpr] =
    if CompiledExpr.isOp(e) then
      e.children
        .flatMap { c =>
          val own =
            if CompiledExpr.isOp(c) && CompiledExpr.inRegisters(c.ptype) then
              Seq(c)
            else
              Nil
          own ++ operands(c)
        }
    else
      Nil

  // `e` reading temporary `k` in the place of each operand equal to `t`
  private def withTemp(e: VExpr, t: VExpr, k: Int): VExpr =
    if !CompiledExpr.isOp(e) then
      e
    else
      VExprs.mapChildren(
        e,
        c =>
          if c == t then
            CompiledExpr.TempRef(k, t.ptype)
          else
            withTemp(c, t, k)
      )

  // `e` over the values of the temporaries, as the columns of common subexpressions hold them
  // `e` reading each temporary as a column after the batch's (see withTemps), which a guarded
  // part's rows gather as they do the batch's columns
  private def overTemps(e: VExpr, base: Int): VExpr =
    e match
      case CompiledExpr.TempRef(k, t) =>
        ColRef(base + k, t, s"temp${k}")
      case _ if e.children.isEmpty =>
        e
      case _ =>
        VExprs.mapChildren(e, overTemps(_, base))

  private def withTemps(b: Batch, values: Seq[Vec]): Batch = Batch(b.columns ++ values, b.size)

  // The rows of each output of a program, one after another, or its error
  private def outcomes(vs: => Seq[Vec]): Outcome =
    try
      Right(vs.flatMap(v => outcome(Materialized(v), null).toOption.get))
    catch
      case e: Exception =>
        Left(errorOf(e))

  private def rowsOf(v: Vec): Seq[Any] = (0 until v.size).map(v.get)

  test("read a temporary inside a guarded part at its rows when a layer falls back") {
    val long = PType.Int64
    val x    = ColRef(0, long, "x")
    val c    = ColRef(1, long, "c")
    // c = 0 OR temp0 // c > 9 over temp0 = x + 1: the kernels evaluate the right side, which
    // divides by c, over the rows where c = 0 doesn't hold only
    val temps = IndexedSeq(Arith(ArithOp.Add, x, Const(1L, long), long))
    val out   = OrExpr(
      Compare(CmpOp.Eq, c, Const(0L, long)),
      Compare(
        CmpOp.Gt,
        Arith(ArithOp.IntDiv, CompiledExpr.TempRef(0, long), c, long),
        Const(9L, long)
      )
    )
    val b = Batch(
      Array(
        LongVec(long, Array(10L, 20L, 30L, 40L), null),
        LongVec(long, Array(0L, 2L, 0L, 5L), null)
      ),
      4
    )
    val p = CompiledExpr.compileAll(IndexedSeq(out), temps)
    rowsOf(p.fallbackAll(b).head) shouldBe Seq(true, true, true, false)
    rowsOf(p.evalAll(b).head) shouldBe Seq(true, true, true, false)
  }

  test("encode a String-held column whole when a temporary reads past an output's prefix") {
    val long = PType.Int64
    val str  = ColRef(0, PType.Str, "s")
    // The output reads substring(s, 1, 1) only, and its temporary length(s)
    val temps = IndexedSeq(call("length", str))
    val out   = Arith(
      ArithOp.Add,
      call("length", call("substring", str, Const(1L, long), Const(1L, long))),
      CompiledExpr.TempRef(0, long),
      long
    )
    val values = Array("abcdef", "x", "", "\u00e9t\u00e9")
    val b      = Batch(Array(StrVec(values, null)), values.length)
    val p      = CompiledExpr.compileAll(IndexedSeq(out), temps)
    rowsOf(p.evalAll(b).head) shouldBe Seq(7L, 2L, 0L, 4L)
  }

  test("evaluate programs of several outputs over shared temporaries as their kernels do") {
    val types    = numeric ++ Seq(PType.Bool, PType.Str)
    val rnd      = Random(sys.env.get("COMPILED_EXPR_LAYER_SEED").map(_.toInt).getOrElse(31))
    var programs = 0
    var direct   = 0
    (0 until 600).foreach { k =>
      val e  = tree(types(k % types.size), 3 + rnd.nextInt(2), rnd)
      val ts = operands(e).distinct
      if CompiledExpr.isOp(e) && ts.nonEmpty then
        // Two temporaries, the second reading the first when it contains it
        val t0     = ts(rnd.nextInt(ts.size))
        val t1     = ts.find(x => x != t0 && operands(x).contains(t0))
        val temps0 = t1.toSeq.map(withTemp(_, t0, 0))
        // A second output reads the first temporary
        val cast  = CastExpr(CompiledExpr.TempRef(0, t0.ptype), PType.Int64)
        val plus1 = Arith(ArithOp.Add, Const(1L, PType.Int64), cast, PType.Int64)
        val outs  =
          IndexedSeq(
            withTemp(t1.fold(withTemp(e, t0, 0))(x => withTemp(withTemp(e, x, 1), t0, 0)), t0, 0)
          ) ++ Option.when(CompiledExpr.isOp(cast) && CompiledExpr.isOp(plus1))(plus1)
        val temps = IndexedSeq(t0) ++ temps0
        if CompiledExpr.isOp(outs.head) then
          programs += 1
          sizes.foreach { size =>
            val b      = batch(size, k * 11 + size)
            val oracle = outcomes {
              val values = mutable.ArrayBuffer.empty[Vec]
              val base   = b.numColumns
              temps.foreach(t => values += overTemps(t, base).eval(withTemps(b, values.toSeq)))
              outs.map(overTemps(_, base).eval(withTemps(b, values.toSeq)))
            }
            val p        = CompiledExpr.compileAll(outs, temps)
            val compiled = outcomes {
              // As CompiledLayer: an empty batch evaluates by the kernels
              val vs =
                if size == 0 then
                  null
                else
                  p.evalAll(b)
              if vs == null then
                p.fallbackAll(b).toSeq
              else
                if size >= 1023 then
                  direct += 1
                vs.toSeq
            }
            if !same(compiled, oracle) then
              fail(
                s"${outs.map(_.display)} over ${temps.map(_.display)}, ${size} rows: ${difference(
                    compiled,
                    oracle
                  )}"
              )
          }
        end if
      end if
    }
    debug(s"programs ${programs}, batches without fallback ${direct}")
    (programs >= 150) shouldBe true
    (direct >= programs) shouldBe true
  }

  // `e` with each subtree equal to `o` replaced by `p`
  private def substitute(e: VExpr, o: VExpr, p: VExpr): VExpr =
    if e == o then
      p
    else if e.children.isEmpty then
      e
    else
      VExprs.mapChildren(e, substitute(_, o, p))

  // Roots that repeat each other's operator subtrees, so that `share` makes temporaries and columns
  private def sharingRoots(rnd: Random, types: IndexedSeq[PType]): IndexedSeq[VExpr] =
    val roots = mutable
      .ArrayBuffer
      .from(
        (0 until 2 + rnd.nextInt(4)).map(_ =>
          tree(types(rnd.nextInt(types.size)), 2 + rnd.nextInt(3), rnd)
        )
      )
    (1 until roots.size).foreach { i =>
      (0 until 1 + rnd.nextInt(3)).foreach { _ =>
        val own  = operands(roots(i))
        val pool = roots.indices.filter(_ != i).flatMap(j => operands(roots(j)) ++ Seq(roots(j)))
        if own.nonEmpty && pool.nonEmpty then
          val o  = own(rnd.nextInt(own.size))
          val ps = pool.filter(p => p.ptype == o.ptype && p != o && CompiledExpr.isOp(p))
          if ps.nonEmpty then
            roots(i) = substitute(roots(i), o, ps(rnd.nextInt(ps.size)))
      }
    }
    // A root reading a part of another, and a root that is that part
    val parts = roots.flatMap(operands).filter(p => numeric.contains(p.ptype))
    if parts.nonEmpty && rnd.nextBoolean() then
      val p = parts(rnd.nextInt(parts.size))
      roots +=
        Arith(ArithOp.Add, Const(1.0, PType.Float64), CastExpr(p, PType.Float64), PType.Float64)
      if rnd.nextBoolean() then
        roots += p
    roots.toIndexedSeq

  private def cell(v: Vec, i: Int): Any =
    if v.isNull(i) then
      null
    else
      v.get(i) match
        case d: Double =>
          java.lang.Double.doubleToLongBits(d)
        case other =>
          other

  // The rows of an operator's batches, or its error
  private def drained(op: => Operator): Either[String, Seq[Seq[Any]]] =
    try
      Right(op.drain().flatMap(b => (0 until b.size).map(i => b.columns.toSeq.map(cell(_, i)))))
    catch
      case e: Exception =>
        Left(errorOf(e))

  // An error a query's values raise, not a fault of the engine's
  private def valueError(e: String): Boolean =
    e.startsWith("java.lang.ArithmeticException") ||
      e.startsWith("wvlet.lang.api.WvletLangException")

  // Equal rows, or value errors of both: shared parts and programs may fail on another root first
  private def sameRows(
      a: Either[String, Seq[Seq[Any]]],
      b: Either[String, Seq[Seq[Any]]]
  ): Boolean =
    (a, b) match
      case (Left(x), Left(y)) =>
        valueError(x) && valueError(y)
      case _ =>
        a == b

  // What `shareAudit` found: the failures, the layers that compiled programs compute, and how many of
  // the compared layers and filters gave rows rather than an error
  private case class ShareAudit(failures: Seq[String], programs: Int, layers: Int, filters: Int)

  // Compares `count` random layers of `seed` with the kernels. One failing root fails a whole layer, so
  // a layer that fails is compared again with the roots that give rows
  private def shareAudit(seed: Int, count: Int): ShareAudit =
    val types    = numeric ++ Seq(PType.Bool, PType.Str)
    val rnd      = Random(seed)
    val failures = mutable.ArrayBuffer.empty[String]
    var programs = 0
    var layers   = 0
    var filters  = 0
    (0 until count).foreach { k =>
      val roots   = sharingRoots(rnd, types)
      val batches = Seq(1025, 3, 1024, 1)
        .zipWithIndex
        .map((n, j) => batch(n, seed * 31 + k * 7 + j))
      val schema = Schema(
        batches.head.columns.toIndexedSeq.zipWithIndex.map((v, i) => Field(s"c${i}", v.ptype))
      )
      def input: Operator                                        = BatchesOp(schema, batches)
      def project(op: Operator, es: IndexedSeq[VExpr]): Operator = ProjectOp(
        op,
        es,
        Schema(es.indices.map(i => Field(s"r${i}", es(i).ptype)))
      )

      def compareLayer(roots: IndexedSeq[VExpr]): Unit =
        def label = s"seed ${seed}, layer ${k}: ${roots.map(_.display).mkString(", ")}"
        // A projection's expressions, as Lowering shares them with the compiler on
        val oracle    = drained(project(input, roots))
        var byProgram = false
        val compiled  = drained {
          val (in, es) = CommonSubexpressions.share(
            input,
            roots,
            finish = CompiledExpr.rewrite,
            programs = true,
            rootsInPrograms = true
          )
          byProgram = es.exists(_.isInstanceOf[CompiledOutput])
          project(in, es)
        }
        if byProgram then
          programs += 1
          if oracle.isRight then
            layers += 1
        if !sameRows(compiled, oracle) then
          val plain = drained {
            val (in, es) = CommonSubexpressions.share(input, roots)
            project(in, es)
          }
          failures +=
            s"projection, ${label}: share without programs ${
                if sameRows(plain, oracle) then
                  "agrees"
                else
                  "also differs"
              }; ${firstDifference(compiled, oracle)}"
        // Aggregate inputs: shared by programs, each root then compiled whole
        val agg = drained {
          val (in, es) = CommonSubexpressions.share(
            input,
            roots,
            finish = CompiledExpr.rewrite,
            finishRoot = Some(identity),
            programs = true
          )
          project(in, es.map(CompiledExpr.rewrite))
        }
        if !sameRows(agg, oracle) then
          failures += s"aggregate inputs, ${label}: ${firstDifference(agg, oracle)}"
      end compareLayer

      // A filter over the conditions among the roots, ANDed and ORed. Returns whether it gave rows
      def compareFilter(conds: IndexedSeq[VExpr]): Boolean =
        val cond = conds.reduce((a, b) =>
          if rnd.nextBoolean() then
            AndExpr(a, b)
          else
            OrExpr(a, b)
        )
        val keep     = Array.range(0, schema.size)
        val expected = drained(FilterOp(input, cond))
        val actual   = drained {
          val (in, cs) = CommonSubexpressions.share(
            input,
            IndexedSeq(cond),
            finish = CompiledExpr.rewrite,
            finishRoot = Some(CompiledExpr.rewriteCondition),
            programs = true,
            condition = true
          )
          FilterOp(in, cs.head, keep)
        }
        if !sameRows(actual, expected) then
          val plain = drained {
            val (in, cs) = CommonSubexpressions.share(input, IndexedSeq(cond), condition = true)
            FilterOp(in, cs.head, keep)
          }
          failures +=
            s"filter ${cond.display}, seed ${seed}, layer ${k}: share without programs ${
                if sameRows(plain, expected) then
                  "agrees"
                else
                  "also differs"
              }; ${firstDifference(actual, expected)}"
        if expected.exists(_.nonEmpty) then
          filters += 1
        expected.isRight
      end compareFilter

      compareLayer(roots)
      val fine = roots.filter(r => drained(project(input, IndexedSeq(r))).isRight)
      if fine.size >= 2 && fine.size < roots.size then
        compareLayer(fine)
      val conds = roots.filter(_.ptype == PType.Bool)
      if conds.nonEmpty && !compareFilter(conds) then
        val fineConds = fine.filter(_.ptype == PType.Bool)
        if fineConds.nonEmpty then
          compareFilter(fineConds)
    }
    ShareAudit(failures.toSeq, programs, layers, filters)

  end shareAudit

  private def firstDifference(
      a: Either[String, Seq[Seq[Any]]],
      b: Either[String, Seq[Seq[Any]]]
  ): String =
    (a, b) match
      case (Right(x), Right(y)) =>
        val i = x.indices.find(i => i >= y.size || x(i) != y(i)).getOrElse(x.size)
        s"${x.size} rows compiled, ${y.size} by the kernels; row ${i}: ${x.lift(i)} vs ${y.lift(i)}"
      case _ =>
        s"${a.left.toOption.getOrElse("rows")} compiled, ${b
            .left
            .toOption
            .getOrElse("rows")} by the kernels"

  test(
    "compute random layers, aggregate inputs, and filters through shared parts as the kernels do"
  ) {
    // COMPILED_EXPR_SHARE_SEEDS=1-500 sweeps seeds; by default one seed
    val seeds =
      sys.env.get("COMPILED_EXPR_SHARE_SEEDS") match
        case Some(r) =>
          val Array(a, b) = r.split("-").map(_.toInt)
          a to b
        case None =>
          Seq(5)
    val results  = seeds.map(shareAudit(_, 120))
    val failures = results.flatMap(_.failures)
    debug(
      s"programs ${results.map(_.programs).sum}, with rows ${results.map(_.layers).sum}, " +
        s"filters with rows ${results.map(_.filters).sum}"
    )
    failures.take(20).foreach(f => warn(f))
    failures shouldBe Nil
    (results.map(_.programs).sum >= seeds.size * 40) shouldBe true
    (results.map(_.layers).sum >= seeds.size * 30) shouldBe true
    (results.map(_.filters).sum >= seeds.size * 20) shouldBe true
  }

  // The positions of the TRUE rows, or the error
  private def positionsOf(f: => Array[Int]): Either[String, Seq[Int]] =
    try
      Right(Option(f).map(_.toSeq).getOrElse(Seq(-1)))
    catch
      case e: Exception =>
        Left(errorOf(e))

  test("select the positions of the rows of a condition's TRUE values as the kernels do") {
    val rnd      = Random(43)
    var compiled = 0
    var direct   = 0
    (0 until 400).foreach { k =>
      val e = tree(PType.Bool, 2 + rnd.nextInt(3), rnd)
      CompiledExpr.rewrite(e) match
        case c: CompiledExpr =>
          compiled += 1
          sizes.foreach { size =>
            val b        = batch(size, k * 5 + size)
            val expected = positionsOf(b.maskPositions(Kernels.trueMask(e.eval(b))))
            val actual   = positionsOf(CompiledExpr(c.tree).positions(b))
            val ok       =
              (actual, expected) match
                case (Left(x), Left(y)) =>
                  x.takeWhile(_ != ':') == y.takeWhile(_ != ':')
                case _ =>
                  actual == expected
            if !ok then
              fail(
                s"${e.display} over ${size} rows: ${actual} compiled, ${expected} by the kernels"
              )
            if expected.isRight && size >= 1023 && CompiledExpr.compile(c.tree).positions(b) != null
            then
              direct += 1
          }
        case _ =>
    }
    debug(s"compiled ${compiled}, batches without fallback ${direct}")
    (compiled >= 150) shouldBe true
    (direct >= compiled) shouldBe true
  }

  private val n  = ColRef(0, PType.Int32, "n")
  private val d  = ColRef(1, PType.Int32, "d")
  private val s  = ColRef(2, PType.Str, "s")
  private val ok = ColRef(3, PType.Bool, "ok")

  // Divisors with zeros, and words where `ok` is false
  private def guardBatch(size: Int): Batch =
    val rnd = Random(size)
    val ds  = Array.tabulate(size)(i => rnd.nextInt(5) - 2)
    val ws  = Array.tabulate(size)(i => rnd.nextInt(3) != 0)
    Batch(
      Array(
        IntVec(PType.Int32, Array.tabulate(size)(i => rnd.nextInt(100) - 50), null),
        IntVec(PType.Int32, ds, null),
        StrVec(
          Array.tabulate(size)(i =>
            if ws(i) then
              (i % 50).toString
            else
              "x"
          ),
          null
        ),
        BoolVec(ws, null)
      ),
      size
    )

  private def compiles(e: VExpr): CompiledExpr =
    CompiledExpr.rewrite(e) match
      case c: CompiledExpr =>
        c
      case other =>
        fail(s"Not compiled: ${other}")

  test("fail on no row that a guard keeps from a branch") {
    val int = PType.Int32
    // CASE WHEN d <> 0 THEN n % d + 1 END: a check the active rows skip
    val mod = CaseWhen(
      Seq(
        (
          Compare(CmpOp.Ne, d, Const(0, int)),
          Arith(ArithOp.Add, Arith(ArithOp.Mod, n, d, int), Const(1, int), int)
        )
      ),
      None,
      int
    )
    // CASE WHEN ok THEN cast(s as int) + 1 ELSE -1 END: a failing leaf on the needed rows only
    val cast = CaseWhen(
      Seq((ok, Arith(ArithOp.Add, CastExpr(s, int), Const(1, int), int))),
      Some(Const(-1, int)),
      int
    )
    // NOT ok OR cast(s as int) > 3, and d = 0 OR n // d > 1: right sides guarded by the left
    val or  = OrExpr(NotExpr(ok), Compare(CmpOp.Gt, CastExpr(s, int), Const(3, int)))
    val and = AndExpr(
      Compare(CmpOp.Ne, d, Const(0, int)),
      Compare(CmpOp.Gt, Arith(ArithOp.IntDiv, n, d, int), Const(1, int))
    )
    // COALESCE(CASE WHEN ok THEN NULL ELSE 0 END, cast(s as int) * 2)
    val coalesce = Coalesce(
      Seq(
        CaseWhen(Seq((ok, Const(null, int))), Some(Const(0, int)), int),
        Arith(ArithOp.Mul, CastExpr(s, int), Const(2, int), int)
      ),
      int
    )
    Seq(mod, cast, or, and, coalesce).foreach { e =>
      val c = compiles(e)
      sizes.foreach { size =>
        val b = guardBatch(size)
        val o = outcome(c, b)
        shouldBeSame(o, outcome(e, b))
        o.isRight shouldBe true
        if size > 0 then
          // Without falling back to the kernels
          (CompiledExpr.compile(c.tree).eval(b) != null) shouldBe true
      }
    }
  }

  test("fail as the kernels do on a row that reaches a failing part") {
    val int = PType.Int32
    val e   = Arith(ArithOp.Add, Arith(ArithOp.Mod, n, d, int), Const(1, int), int)
    val c   = compiles(e)
    val b   = guardBatch(100)
    val o   = outcome(c, b)
    shouldBeSame(o, outcome(e, b))
    o.isLeft shouldBe true
  }

  test("look a CASE over one integer or one string up in a table") {
    val int    = PType.Int32
    val digits = (0 until 5).map(k => (Compare(CmpOp.Eq, n, Const(k, int)), Const(k * 10, int)))
    val sw     = CaseWhen(digits, Some(Arith(ArithOp.Mul, n, Const(2, int), int)), int)
    val c      = compiles(sw.copy(lookup = true))
    // The compiled tree leaves the kernel's table out
    c.tree shouldMatch {
      case x: CaseWhen if !x.lookup =>
    }
    val b = guardBatch(2000)
    shouldBeSame(outcome(c, b), outcome(sw, b))
    val strs = (0 until 5).map(k =>
      (Compare(CmpOp.Eq, s, Const(k.toString, PType.Str)), Arith(ArithOp.Add, n, n, int))
    )
    val byString = CaseWhen(strs, None, int, lookup = true)
    val cs       = compiles(byString)
    cs.tree shouldMatch {
      case x: CaseWhen if !x.lookup =>
    }
    shouldBeSame(outcome(cs, b), outcome(byString, b))
  }

  test("keep a nested concatenation of an unpaired surrogate as a leaf") {
    val inner = call("concat", s, Const("\uD800", PType.Str))
    val outer = call("concat", s, inner)
    val c     = compiles(outer)
    val b     = guardBatch(100)
    shouldBeSame(outcome(c, b), outcome(outer, b))
  }

  test("compile string functions over bytes as their kernels compute them") {
    val values = Array(
      " Ab c ",
      "",
      null,
      "\u3000\u00e9X\u00a0",
      "\u2000 \u2000",
      "Straße",
      "İı",
      "a\uD83D\uDE00B ",
      "aaa"
    )
    val nulls = values.map(_ == null)
    val utf8  = values.map(v =>
      if v == null then
        Array.emptyByteArray
      else
        v.getBytes(java.nio.charset.StandardCharsets.UTF_8)
    )
    val held = StrVec.ofBytes(utf8.flatten, utf8.scanLeft(0)(_ + _.length), nulls, values.length)
    val withSurrogate = values :+ "ab\uD800"
    val batches       = Seq(
      Batch(Array(StrVec(values, nulls)), values.length),
      Batch(Array(held), values.length)
    )
    val fallback = Batch(
      Array(StrVec(withSurrogate, withSurrogate.map(_ == null))),
      withSurrogate.length
    )
    val str                   = ColRef(0, PType.Str, "s")
    def lit(s: String): VExpr = Const(s, PType.Str)
    Seq(
      call("length", call("trim", str)),
      call("length", call("ltrim", call("upper", str))),
      call("length", call("rtrim", call("lower", str))),
      Compare(CmpOp.Eq, call("upper", str), lit("STRASSE")),
      call("starts_with", call("lower", str), lit("a")),
      call("starts_with", call("trim", str), call("substring", str, Const(1L, PType.Int64))),
      LikeExpr(call("replace", str, lit("a"), lit("é")), "%é%", negate = false),
      LikeExpr(call("trim", str), "a%", negate = true),
      call("length", call("replace", str, lit("aa"), lit(""))),
      call("length", call("to_utf8", call("upper", str)))
    ).foreach { e =>
      val c = compiles(e)
      batches.foreach { b =>
        // Over bytes, without falling back to the kernels
        (CompiledExpr.compile(c.tree).eval(b) != null) shouldBe true
        outcome(c, b) shouldBe outcome(e, b)
      }
      outcome(c, fallback) shouldBe outcome(e, fallback)
    }
  }

  test("compile the date parts of DATE and TIMESTAMP leaves as their kernels compute them") {
    val days   = Array(0, -1, 59, 11016, -719468, 2932896, Int.MaxValue, Int.MinValue, 19723, 0)
    val micros = Array(
      0L,
      -1L,
      86399999999L,
      1704067200123456L,
      -62135596800000000L,
      Long.MaxValue,
      Long.MinValue,
      951782400000001L,
      253402300799999999L,
      0L
    )
    val nulls = Array.tabulate(days.length)(_ == days.length - 1)
    val b     = Batch(
      Array(
        IntVec(PType.Date, days, nulls),
        LongVec(PType.Timestamp, micros, nulls),
        LongVec(PType.TimestampTz, micros, null)
      ),
      days.length
    )
    val leaves = Seq(
      ColRef(0, PType.Date, "d"),
      ColRef(1, PType.Timestamp, "t"),
      ColRef(2, PType.TimestampTz, "z")
    )
    val one = Const(1L, PType.Int64)
    for
      x    <- leaves
      part <- partNames ++ Seq("ms", "us", "doy", "dow")
    do
      val fns =
        Seq(call("date_part", Const(part, PType.Str), x)) ++
          Option.when(partNames.contains(part))(call(part, x))
      fns.foreach { f =>
        val e = Arith(ArithOp.Add, f, one, PType.Int64)
        val c = compiles(e)
        (CompiledExpr.compile(c.tree).eval(b) != null) shouldBe true
        outcome(c, b) shouldBe outcome(e, b)
      }
    Seq("year", "quarter", "month", "week", "day", "hour", "minute", "second").foreach { field =>
      leaves.foreach { x =>
        val e =
          RowFns(s"extract_${field}", Seq(x), PType.Int64)(
            "extract",
            field,
            x.ptype,
            field == "year"
          )
        val c = compiles(e)
        outcome(c, b) shouldBe outcome(e, b)
      }
    }
  }

  test("encode a String-held column only as far as its substrings read") {
    val values = Array(
      "13-555",
      "1",
      "",
      null,
      "\u00e9\u00e8x-y",
      "\uD83D\uDE00\uD83D\uDE01ab",
      "a\uD83D\uDE00",
      "ab\uD800",
      "abc\uD800"
    )
    val col                          = StrVec(values, values.map(_ == null))
    val b                            = Batch(Array(col), values.length)
    val str                          = ColRef(0, PType.Str, "s")
    def sub(k: Long, l: Long): VExpr = call(
      "substring",
      str,
      Const(k, PType.Int64),
      Const(l, PType.Int64)
    )
    Seq(
      call("concat", sub(1, 2), sub(2, 1)),
      call("concat", sub(1, 3), Const("|", PType.Str)),
      Compare(CmpOp.Eq, sub(2, 1), Const("\uD83D\uDE01", PType.Str)),
      // Reads past the prefix: the whole column
      call("concat", sub(1, 1), str)
    ).foreach { e =>
      val c = compiles(e)
      shouldBeSame(outcome(c, b), outcome(e, b))
    }
    // The unpaired surrogates lie past the prefix, so no row falls back
    (CompiledExpr.compile(call("concat", sub(1, 2), sub(2, 1))).eval(b) != null) shouldBe true
    (CompiledExpr.compile(call("concat", sub(1, 1), str)).eval(b) == null) shouldBe true
  }

  test("leave a substring IN list to its region comparison") {
    val sub = call("substring", s, Const(1L, PType.Int64), Const(2L, PType.Int64))
    val in  = InList(sub, Set("13", "31"), false, false, substringRegions = true)
    CompiledExpr.rewrite(in) shouldBe in
    CompiledExpr.rewriteCondition(AndExpr(in, ok)) shouldBe AndExpr(in, ok)
  }

  test("compile below the top-level ANDs and ORs of a filter condition") {
    val int  = PType.Int32
    val gt   = Compare(CmpOp.Gt, Arith(ArithOp.Add, n, Const(1, int), int), Const(0, int))
    val lt   = Compare(CmpOp.Lt, Arith(ArithOp.Mul, n, d, int), Const(5, int))
    val cond = AndExpr(gt, OrExpr(lt, NotExpr(ok)))
    CompiledExpr.rewriteCondition(cond) shouldBe
      AndExpr(CompiledExpr(gt), OrExpr(CompiledExpr(lt), NotExpr(ok)))
    CompiledExpr.rewrite(cond) shouldBe CompiledExpr(cond)
    // A condition over one string column stays for its dictionary entries
    val strs = NotExpr(
      OrExpr(
        Compare(CmpOp.Eq, s, Const("a", PType.Str)),
        Compare(CmpOp.Eq, s, Const("b", PType.Str))
      )
    )
    CompiledExpr.rewrite(strs) shouldBe strs
  }

  test("evaluate by the kernels after too many batches fall back") {
    val int = PType.Int32
    val e   = Arith(ArithOp.Add, Arith(ArithOp.Mod, n, d, int), Const(1, int), int)
    val c   = compiles(e)
    // Divisors without zeros except in a one-row batch
    val fine = Batch(Array(IntVec(int, Array(4, 5, 6), null), IntVec(int, Array(1, 2, 3), null)), 3)
    val zero = Batch(Array(IntVec(int, Array(4), null), IntVec(int, Array(0), null)), 1)
    (0 until 15).foreach(_ => shouldBeSame(outcome(c, fine), outcome(e, fine)))
    c.isDisabled shouldBe false
    (0 until 2).foreach(_ => outcome(c, zero).isLeft shouldBe true)
    c.isDisabled shouldBe true
    shouldBeSame(outcome(c, fine), outcome(e, fine))
  }

  test("let BIGINT arithmetic overflow in no NULL row, as INTEGER arithmetic does") {
    // A CASE leaves another branch's value in its NULL rows
    val l = LongVec(PType.Int64, Array(Long.MaxValue, 1L), Array(true, false))
    val r = LongVec(PType.Int64, Array(1L, 1L), null)
    ArithOp
      .values
      .filter(op => op == ArithOp.Add || op == ArithOp.Sub || op == ArithOp.Mul)
      .foreach { op =>
        val v = Kernels.arith(
          op,
          l,
          op match
            case ArithOp.Sub =>
              LongVec(PType.Int64, Array(-1L, 1L), null)
            case ArithOp.Mul =>
              LongVec(PType.Int64, Array(2L, 1L), null)
            case _ =>
              r
          ,
          PType.Int64
        )
        v.isNull(0) shouldBe true
        v.get(1) shouldBe (
          op match
            case ArithOp.Sub =>
              0L
            case ArithOp.Mul =>
              1L
            case _ =>
              2L
        )
      }
  }

  test("keep a NULL literal branch NULL when a guard evaluates it over some rows") {
    val b = guardBatch(4)
    Guarded.onRows(b, PType.Int32, Array(1, 2), _ => null) shouldBe null
  }

end CompiledExprTest
