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
package wvlet.lang.engine

import wvlet.lang.compiler.*
import wvlet.lang.engine.exec.FilterOp
import wvlet.lang.engine.exec.HashAggOp
import wvlet.lang.engine.exec.HashJoinOp
import wvlet.lang.engine.exec.Operator
import wvlet.lang.engine.exec.PartitionedAggOp
import wvlet.lang.engine.exec.ProjectOp
import wvlet.lang.engine.exec.SortOp
import wvlet.lang.engine.exec.WindowOp
import wvlet.lang.engine.expr.AsciiByteReaders
import wvlet.lang.engine.expr.AsciiBytesKernel
import wvlet.lang.engine.expr.CastExpr
import wvlet.lang.engine.expr.CompiledExpr
import wvlet.lang.engine.expr.CompiledOutput
import wvlet.lang.engine.expr.TempColumn
import wvlet.lang.engine.expr.FusedArith
import wvlet.lang.engine.expr.LikeExpr
import wvlet.lang.engine.expr.RowFn
import wvlet.lang.engine.expr.SubstringKernel
import wvlet.lang.engine.expr.Utf8Digest
import wvlet.lang.engine.expr.Utf8Kernel
import wvlet.lang.engine.expr.VExpr
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

/**
  * `compiled_exprs`: lowering compiles the expressions of projections and filters, after common
  * subexpressions are shared, with the same rows and plan text; `fused_arith` then fuses nothing
  */
class EngineCompiledExprsTest extends UniTest:
  private val options = OptimizerOptions().withValidatePlans(true)
  private val on      = WvletEngine(optimizer = options)
  private val off     = on.withOptimizer(options.withDisabled(Optimization.CompiledExprs))

  private val compiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
  )

  private val digits = "[[0], [1], [2], [3], [4], [5], [6], [7], [8], [9]]"

  // Comparisons, AND / OR, a CASE over an integer, and COALESCE over generated keys
  private val query =
    s"""from ${digits} as a(x)
       |cross join ${digits} as b(y)
       |cross join ${digits} as c(z)
       |add x + 10 * y + 100 * z as k
       |where k % 7 + k % 3 > 2 and (k * 2 > 50 or k % 5 = 0)
       |add case k % 8 when 0 then 10 when 1 then 20 when 2 then 30 else k * 2 as v
       |add coalesce(case when k % 3 = 0 then k, k + 1, 0) as w
       |add case when k > 300 and v > 20 then 1 else 0 as big
       |agg _.count as n, v.sum as sv, w.sum as sw, big.sum as sb, v.max as mx""".stripMargin

  // q4h's shape over generated keys: hex digits of a SHA-256 through a CASE, casts to text and a
  // concatenation, and s5's: the bytes of a binary SHA-256 as two BIGINTs
  private val strings =
    s"""def hexv(c: string): int =
       |  case c
       |    when '0' then 0 when '1' then 1 when '2' then 2 when '3' then 3
       |    when '4' then 4 when '5' then 5 when '6' then 6 when '7' then 7
       |    when '8' then 8 when '9' then 9 when 'a' then 10 when 'b' then 11
       |    when 'c' then 12 when 'd' then 13 when 'e' then 14 when 'f' then 15
       |    else 0
       |
       |from ${digits} as a(x)
       |cross join ${digits} as b(y)
       |cross join ${digits} as c(z)
       |add x + 10 * y + 100 * z as k
       |add (hexv((k::string).sha256.substring(1, 1)) * 16 + hexv((k::string).sha256.substring(2, 1)))::int::string + '-' + (hexv((k::string).sha256.substring(3, 1)) + k)::string as out
       |add k::string.to_utf8.sha256 as h
       |add h.substring(1, 8).from_big_endian_64.xor(h.substring(9, 8).from_big_endian_64) as id
       |agg _.count as n, out.max as mx, out.min as mn, id.max as imx, id.min as imn""".stripMargin

  private def run[A](body: Relation => Context ?=> A): A = runOf(query)(body)

  private def runOf[A](query: String)(body: Relation => Context ?=> A): A =
    val unit           = CompilationUnit.fromWvletString(query)
    val r              = compiler.compileSingleUnit(unit)
    given ctx: Context = r.context
    val q              = queryOf(unit.executionPlan).getOrElse(fail(s"No query in ${query}"))
    body(q)

  private def queryOf(e: ExecutionPlan): Option[Relation] =
    e match
      case ExecuteQuery(q: Relation) =>
        Some(q)
      case ExecuteTasks(ts) =>
        ts.iterator.flatMap(queryOf).nextOption()
      case _ =>
        None

  /** The expressions of the physical plan's projections and filters that are `wrapper`s */
  private def count(e: WvletEngine, wrapper: VExpr => Boolean, q: String = query): Int =
    def countIn(x: VExpr): Int =
      (
        if wrapper(x) then
          1
        else
          0
      ) + x.children.map(countIn).sum
    def collect(op: Operator): Int =
      (
        op match
          case p: ProjectOp =>
            p.exprs.map(countIn).sum
          case f: FilterOp =>
            countIn(f.cond)
          case _ =>
            0
      ) + op.children.map(collect).sum
    runOf(q)(r => collect(e.physicalPlan(r)))

  private def isCompiled(x: VExpr): Boolean =
    x.isInstanceOf[CompiledExpr] || x.isInstanceOf[CompiledOutput]

  private def compiled(e: WvletEngine): Int = count(e, isCompiled)

  private val textCalls = Set(
    "substring",
    "sha256",
    "concat",
    "to_utf8",
    "lower",
    "upper",
    "trim",
    "ltrim",
    "rtrim",
    "length",
    "starts_with",
    "replace",
    "year",
    "month",
    "day",
    "quarter",
    "week",
    "hour",
    "minute",
    "second",
    "date_part"
  )

  // The string calls, LIKEs, and casts to text that no compiled expression computes
  private def uncompiledText(e: WvletEngine, q: String): Int =
    def in(x: VExpr): Int =
      x match
        case _: CompiledExpr | _: CompiledOutput | _: TempColumn =>
          0
        case r: RowFn if textCalls.contains(r.name) =>
          1 + r.children.map(in).sum
        case l: LikeExpr =>
          1 + l.children.map(in).sum
        case c: CastExpr if c.ptype == wvlet.lang.engine.vector.PType.Str =>
          1 + c.children.map(in).sum
        case _ =>
          x.children.map(in).sum
    def collect(op: Operator): Int =
      (
        op match
          case p: ProjectOp =>
            p.exprs.map(in).sum
          case f: FilterOp =>
            in(f.cond)
          case _ =>
            0
      ) + op.children.map(collect).sum
    runOf(q)(r => collect(e.physicalPlan(r)))

  private def fused(e: WvletEngine): Int = count(e, _.isInstanceOf[FusedArith])

  test("compile projections and filters only with compiled_exprs, and fuse them otherwise") {
    (compiled(on) >= 3) shouldBe true
    fused(on) shouldBe 0
    compiled(off) shouldBe 0
    (fused(off) >= 1) shouldBe true
  }

  // A call or cast of the special string and binary kernels
  private def special(e: VExpr): Boolean =
    e match
      case r: RowFn =>
        r.f match
          case _: SubstringKernel | Utf8Kernel | _: Utf8Digest | _: AsciiByteReaders.Kernel |
              _: AsciiBytesKernel =>
            true
          case _ =>
            false
      case c: CastExpr =>
        c.textBytes
      case _ =>
        false

  // A special kernel among the operators the program computes; leaves keep theirs
  private def hasSpecial(e: VExpr): Boolean =
    CompiledExpr.isOp(e) && (special(e) || e.children.exists(hasSpecial))

  test("compile strings and binary values without the special kernels") {
    // The CASE over a hex digit, the casts to text, the concatenation, and the BIGINTs of bytes
    (count(on, isCompiled, strings) >= 2) shouldBe true
    count(
      on,
      {
        case c: CompiledExpr =>
          hasSpecial(c.tree)
        case c: CompiledOutput =>
          (c.layer.outputs ++ c.layer.temps).exists(hasSpecial)
        case _ =>
          false
      },
      strings
    ) shouldBe 0
    // Columns of one substring that common subexpressions share are compiled too
    uncompiledText(on, strings) shouldBe 0
    (count(off, special, strings) >= 3) shouldBe true
    val rows = runOf(strings)(q => on.execute(q)).rows.map(_.toSeq).toSeq
    rows shouldBe runOf(strings)(q => off.execute(q)).rows.map(_.toSeq).toSeq
    rows.size shouldBe 1
  }

  // Case mapping, trims, length, prefixes, LIKE, and replace over ASCII and non-ASCII text
  private val textFunctions =
    s"""from ${digits} as a(x)
       |cross join ${digits} as b(y)
       |cross join ${digits} as c(z)
       |add x + 10 * y + 100 * z as k
       |add (k % 37)::string + ' Ab-' + (k % 11)::string + ' ' as s
       |add if k % 9 = 0 then null else s as sn
       |add case k % 4 when 0 then 'é' when 1 then '😀' when 2 then '\u3000' else 'Z' as c
       |add upper(c + s) as u
       |add trim(lower(c + sn)) as t
       |add length(rtrim(s + c)) as len
       |add if starts_with(ltrim(s), '1') then 1 else 0 as sw
       |add if s + c like '%é%' then 1 else 0 as lk
       |add length(replace(sn, 'Ab', 'é')) as rl
       |group by k % 5 as g
       |select g, u.max as umx, t.min as tmn, len.sum as ls, sw.sum as sws, lk.sum as lks,
       |  rl.sum as rls
       |order by g""".stripMargin

  test("compile case mapping, trims, length, prefixes, LIKE, and replace over bytes") {
    (count(on, isCompiled, textFunctions) >= 1) shouldBe true
    uncompiledText(on, textFunctions) shouldBe 0
    (uncompiledText(off, textFunctions) >= 8) shouldBe true
    runOf(textFunctions)(r => on.explain(r)) shouldBe runOf(textFunctions)(r => off.explain(r))
    val rows = runOf(textFunctions)(q => on.execute(q)).rows.map(_.toSeq).toSeq
    rows shouldBe runOf(textFunctions)(q => off.execute(q)).rows.map(_.toSeq).toSeq
    rows.size shouldBe 5
  }

  // Date parts of a DATE and a TIMESTAMPTZ column, before and after 1970
  private val dateParts =
    s"""from ${digits} as a(x)
       |cross join ${digits} as b(y)
       |cross join ${digits} as c(z)
       |add x + 10 * y + 100 * z as k
       |add date_add('day', k * 37 - 20000, cast('2000-01-01' as date)) as d
       |add to_timestamp(k::long * 7919 * 3600 - 1000000000) as t
       |add year(d) * 10000 + month(d) * 100 + day(d) as ymd
       |add date_part('dow', d) + date_part('doy', d) + week(d) + quarter(d) as dd
       |add hour(t) * 60 + minute(t) + second(t) + date_part('isodow', t) + year(t) as ht
       |group by k % 5 as g
       |select g, ymd.sum as ys, dd.sum as ds, ht.sum as hs, ymd.max as ym
       |order by g""".stripMargin

  test("compile the date parts of DATE and TIMESTAMP columns") {
    (count(on, isCompiled, dateParts) >= 1) shouldBe true
    uncompiledText(on, dateParts) shouldBe 0
    (uncompiledText(off, dateParts) >= 10) shouldBe true
    runOf(dateParts)(r => on.explain(r)) shouldBe runOf(dateParts)(r => off.explain(r))
    val rows = runOf(dateParts)(q => on.execute(q)).rows.map(_.toSeq).toSeq
    rows shouldBe runOf(dateParts)(q => off.execute(q)).rows.map(_.toSeq).toSeq
    rows.size shouldBe 5
  }

  test("keep shared subexpressions that only a projection's program reads in registers") {
    // q4h's shared SHA-256 and its substrings become temporaries, not columns
    (count(on, _.isInstanceOf[TempColumn], strings) >= 2) shouldBe true
    (count(on, _.isInstanceOf[CompiledOutput], strings) >= 1) shouldBe true
    count(off, x => x.isInstanceOf[TempColumn] || x.isInstanceOf[CompiledOutput], strings) shouldBe
      0
    runOf(strings)(q => on.explain(q)) shouldBe runOf(strings)(q => off.explain(q))
  }

  // Aggregate keys, arguments, and FILTERs, and window arguments and keys, over shared parts,
  // under a condition compiled whole, which selects the positions of its rows
  private val aggregates =
    s"""from ${digits} as a(x)
       |cross join ${digits} as b(y)
       |cross join ${digits} as c(z)
       |add x + 10 * y + 100 * z as k
       |where (k % 7 + k % 3) * 2 > 5
       |group by (k % 16 - k % 8) / 8 + k % 3
       |agg _.count as n, ((k % 7) * 2 + k % 5).sum as s, (k % 7 * 3 - k % 5).max as m,
       |  k.count_if(k % 7 + k % 3 > 2) as c""".stripMargin

  private val windows =
    s"""from ${digits} as a(x)
       |cross join ${digits} as b(y)
       |cross join ${digits} as c(z)
       |add x + 10 * y + 100 * z as k
       |select k, (k % 6 * 2 + k % 4).sum over (partition by k % 10 + k % 3 order by k rows[-2,0]) as w
       |order by k
       |limit 20""".stripMargin

  /** The compiled expressions of the aggregates' and windows' inputs */
  private def compiledInputs(e: WvletEngine, q: String): Int =
    def in(x: VExpr): Int =
      (
        if isCompiled(x) then
          1
        else
          0
      ) + x.children.map(in).sum
    def collect(op: Operator): Int =
      (
        op match
          case a: HashAggOp =>
            a.keys.map(in).sum + a.aggs.map(c => c.args.map(in).sum + c.filter.map(in).sum).sum
          case a: PartitionedAggOp =>
            a.keys.map(in).sum + a.aggs.map(c => c.args.map(in).sum + c.filter.map(in).sum).sum
          case w: WindowOp =>
            w.calls.map(c => c.args.map(in).sum + c.partitionBy.map(in).sum).sum
          case _ =>
            0
      ) + op.children.map(collect).sum
    runOf(q)(r => collect(e.physicalPlan(r)))

  test("compile the inputs of aggregates and windows, with the same rows and plan") {
    Seq(aggregates, windows).foreach { q =>
      (compiledInputs(on, q) >= 1) shouldBe true
      compiledInputs(off, q) shouldBe 0
      runOf(q)(r => on.explain(r)) shouldBe runOf(q)(r => off.explain(r))
      val rows = runOf(q)(r => on.execute(r)).rows.map(_.toSeq).toSeq
      rows shouldBe runOf(q)(r => off.execute(r)).rows.map(_.toSeq).toSeq
      (rows.size >= 3) shouldBe true
    }
  }

  // Computed join keys on both sides, a cast to text among them, and computed sort keys
  private val keys =
    s"""from ${digits} as a(x)
       |cross join ${digits} as b(y)
       |add x + 10 * y as k
       |join {
       |  from ${digits} as c(z)
       |  cross join ${digits} as d(w)
       |  select z + 10 * w as m
       |} as r
       |  on (k % 7) * 2 + k % 3 = r.m % 30 + 1 and (k % 4 + 1)::string = (r.m % 4 + 1)::string
       |select k, r.m
       |order by (k % 7) * 2 + k desc, k % 3 + m % 5, m""".stripMargin

  /** The compiled expressions of the sort keys (`sort`) or else the hash join keys */
  private def compiledKeys(e: WvletEngine, q: String, sort: Boolean): Int =
    def in(x: VExpr): Int =
      (
        if isCompiled(x) then
          1
        else
          0
      ) + x.children.map(in).sum
    def collect(op: Operator): Int =
      (
        op match
          case s: SortOp if sort =>
            s.keys.map(k => in(k.expr)).sum
          case j: HashJoinOp if !sort =>
            j.leftKeys.map(in).sum + j.rightKeys.map(in).sum
          case _ =>
            0
      ) + op.children.map(collect).sum
    runOf(q)(r => collect(e.physicalPlan(r)))

  test("compile computed join keys and sort keys, with the same rows and plan") {
    (compiledKeys(on, keys, sort = true) >= 2) shouldBe true
    (compiledKeys(on, keys, sort = false) >= 4) shouldBe true
    compiledKeys(off, keys, sort = true) shouldBe 0
    compiledKeys(off, keys, sort = false) shouldBe 0
    runOf(keys)(r => on.explain(r)) shouldBe runOf(keys)(r => off.explain(r))
    val rows = runOf(keys)(r => on.execute(r)).rows.map(_.toSeq).toSeq
    rows shouldBe runOf(keys)(r => off.execute(r)).rows.map(_.toSeq).toSeq
    (rows.size >= 20) shouldBe true
  }

  test("read shared subexpressions inside a function call's arguments as columns") {
    val q =
      s"""from ${digits} as a(x)
         |cross join ${digits} as b(y)
         |add x + 10 * y as k
         |add sqrt((k % 7 + 1) * 2) + (k % 7 + 1) * 3 as p, ln((k % 7 + 1) * 3) - (k % 7 + 1) as q
         |agg p.sum as ps, q.sum as qs, p.max as pm""".stripMargin
    val rows = runOf(q)(r => on.execute(r)).rows.map(_.toSeq).toSeq
    rows shouldBe runOf(q)(r => off.execute(r)).rows.map(_.toSeq).toSeq
    rows.head.forall(_ != null) shouldBe true
  }

  test("print the same plan with and without compiled_exprs") {
    run(q => on.explain(q)) shouldBe run(q => off.explain(q))
  }

  test("return the same rows with and without compiled_exprs") {
    val r = run(q => on.execute(q)).rows.map(_.toSeq).toSeq
    r shouldBe run(q => off.execute(q)).rows.map(_.toSeq).toSeq
    r.size shouldBe 1
  }

end EngineCompiledExprsTest
