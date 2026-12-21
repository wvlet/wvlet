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
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.exec.AggCall
import wvlet.lang.engine.exec.SortKey
import wvlet.lang.engine.exec.WindowCall
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.runtime.*
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Vec
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import scala.jdk.CollectionConverters.*

/**
  * Ids of the expressions that queries bind: a query planned twice, by planners that share nothing,
  * gives equal ids, and the parts of one plan have equal ids only when `sig` and `==` agree or a
  * listed difference explains it. Expressions of SQL that differ in one constant, unit, type, or
  * option have other ids
  */
class EngineExprIdTest extends UniTest:

  /** The expressions and calls of a runtime plan, in order */
  private def identified(plan: RuntimePlan): Seq[Identified] =
    val out                = Seq.newBuilder[Identified]
    def loop(x: Any): Unit =
      x match
        case c: AggregateCall =>
          out +=
            AggCall(c.name, c.args.map(_.expr), c.distinct, c.filter.map(_.expr), c.ptype, c.order)
          c.exprs.foreach(loop)
        case w: WindowFunction =>
          out +=
            WindowCall(
              w.name,
              w.args.map(_.expr),
              w.partitionBy.map(_.expr),
              w.orderBy.map(k => SortKey(k.expr.expr, k.ascending, k.nullsFirst)),
              w.frame,
              w.ignoreNulls,
              w.ptype
            )
          w.exprs.foreach(loop)
        case e: VExpr =>
          out += e
          e.children.foreach(loop)
        case xs: Iterable[?] =>
          xs.foreach(loop)
        // Rows of a plan-time result aren't expressions
        case _: Batch | _: Vec =>
        case p: Product        =>
          p.productIterator.foreach(loop)
        case _ =>
    loop(plan)
    out.result()

  end identified

  for (suite, i) <- EnginePlanGolden.suites.zipWithIndex do
    test(s"give the expressions of the ${suite.name} queries the same ids when planned again") {
      val (data, tables) = suite.dataDir()
      val c              = EngineConformance(
        suite.specPath,
        Nil,
        e =>
          tables.foreach(t =>
            e.catalog
              .registerParquet(t, s"${data}/${t}.parquet", catalog.BenchmarkKeys.of(suite.name, t))
          )
      )
      val disagreements = IdDisagreements()
      var bound         = 0
      var queries       = 0
      try c
          .units
          .foreach { unit =>
            c.queries(unit) { (name, q) =>
              val expanded = GenSQL.expand(q, summon[Context])
              val a        = identified(c.engine.runtimePlan(expanded))
              val b        = identified(c.engine.runtimePlan(expanded))
              queries += 1
              bound += a.size
              (name -> a.size) shouldBe (name -> b.size)
              a.zip(b)
                .foreach { (x, y) =>
                  if x.id != y.id || x.id.hashCode != y.id.hashCode then
                    fail(s"${name}: planned again, other id: ${x} / ${y}")
                }
              // Every pair of different parts of the plan
              val parts =
                a.collect { case e: VExpr =>
                    e
                  }
                  .map(e => (e, e.display))
                  .distinctBy((e, sig) => (e, sig, e.id))
                  .toIndexedSeq
              for
                k <- parts.indices
                j <- 0 until k
              do
                disagreements.add(parts(k)._1, parts(k)._2, parts(j)._1, parts(j)._2)
            }
          }
      finally c.close()
      end try
      info(s"${queries} queries planned twice: ${bound} expressions and calls, all with equal ids")
      info(s"${disagreements.compared} pairs of parts of one plan compared")
      disagreements.summary.foreach(s => info(s))
      disagreements.failures.take(5) shouldBe Nil
      (queries >= Seq(20, 90)(i)) shouldBe true
      (bound >= Seq(500, 5000)(i)) shouldBe true
    }

  end for

  private val engine = EngineConformance("spec/basic", Nil, _ => ())

  override def afterAll: Unit = engine.close()

  // The second string has two spaces
  private val t =
    """(values
      |  (1, 1.25::double, 2.50::decimal(10,2), 'a b', date '2024-03-15', timestamp '2024-03-15 10:20:30', [3, 1]),
      |  (2, -2.75::double, 1.00::decimal(10,2), 'a  b', date '1995-01-31', timestamp '1995-01-31 23:59:59', [1, 2]),
      |  (3, 0.5::double, -7.25::decimal(10,2), 'x%,y', date '2020-02-29', timestamp '2020-02-29 00:00:00', [])
      |) as t(k, f, n, s, d, ts, xs)""".stripMargin

  // Each call compiles the text again, and the engine plans it with a planner of its own
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("spec/basic"), dbType = DBType.DuckDB)
  )

  private def run[A](source: SourceFile)(f: Context ?=> Relation => A): A =
    val unit      = CompilationUnit(source)
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    f(EngineTPCHBench.queryOf(unit).getOrElse(fail(s"no query: ${source.getContentAsString}")))

  /** The query of k and the expression over t, or over the rows of wvTable for Wvlet's syntax */
  private def query(e: String): SourceFile =
    if e.startsWith("wv:") then
      SourceFile.fromString(
        "q.wv",
        s"from ${wvTable} as t(k, s)\nselect k, ${e.stripPrefix("wv:")} as x\norder by k"
      )
    else
      SourceFile.fromString("q.sql", s"select k, ${e} as x from ${t} order by k")

  private val wvTable = "[[1, 'a b'], [2, 'a  b'], [3, 'x']]"

  /** The bound form of an expression over t */
  private def bind(e: String): VExpr =
    run(query(e)) { q =>
      def find(p: RuntimePlan): Option[VExpr] =
        p match
          case RuntimePlan.Sort(child, _, _) =>
            find(child)
          case RuntimePlan.Project(_, exprs, columns) if columns.last.name == "x" =>
            Some(exprs.last.expr)
          case _ =>
            None
      val p = engine.engine.runtimePlan(q)
      find(p).getOrElse(fail(s"no projection: ${e}: ${p}"))
    }

  private def rows(e: String): Seq[String] =
    run(query(e)) { q =>
      engine.engine.execute(q).rows.map(r => ValueText.typed(r(1))).toSeq
    }

  // Forms with a hole, and what differs in it: every pair of one form is compared
  private val forms: Seq[(String, Seq[String])] = Seq(
    "round(f, @)"  -> Seq("0", "1", "-1"),
    "round(n, @)"  -> Seq("0", "1", "-1"),
    "trunc(n, @)"  -> Seq("0", "1", "-1"),
    "trunc(f, @)"  -> Seq("0", "1"),
    "cast(n as @)" -> Seq("int", "double", "varchar", "decimal(10,1)", "decimal(12,2)", "bigint"),
    "try_cast(s as @)"    -> Seq("int", "bigint", "double", "date"),
    "date_part('@', ts)"  -> Seq("year", "month", "day", "hour", "quarter", "dow", "epoch"),
    "extract(@ from ts)"  -> Seq("year", "month", "day", "minute"),
    "date_trunc('@', ts)" -> Seq("year", "month", "day", "hour"),
    "date_diff('@', d, date '2000-01-01')" -> Seq("year", "month", "day"),
    "date_sub('@', d, date '2000-01-01')"  -> Seq("year", "month", "day"),
    "d + interval '@' day"                 -> Seq("1", "2", "-1"),
    "d + interval '1' @"                   -> Seq("day", "month", "year"),
    "ts + interval '@' hour"               -> Seq("1", "2"),
    "d @ k"                                -> Seq("+", "-"),
    "strftime(ts, '@')"                    -> Seq("%Y", "%m", "%Y-%m", "%y"),
    "replace(s, '@', 'z')"                 -> Seq("a b", "a  b", "a"),
    "s = '@'"                              -> Seq("a b", "a  b", "x%,y", "x"),
    "s like '@'"                           -> Seq("a%", "% %", "x%", "a b"),
    "s like 'x!%%' @"                      -> Seq("escape '!'", "escape '#'", ""),
    "s @ 'A%'"                             -> Seq("like", "not like"),
    "s in (@)"         -> Seq("'a b'", "'a  b'", "'a b', 'x%,y'", "'a b', null", "'x%', 'y'"),
    "s @ ('a b', 'c')" -> Seq("in", "not in"),
    "n in (@)"         -> Seq("2.5", "1", "1, 2.5"),
    "k @ 2"    -> Seq("=", "<>", "<", "<=", ">", ">=", "is distinct from", "is not distinct from"),
    "k @ 2 "   -> Seq("+", "-", "*", "/", "%"),
    "k + @"    -> Seq("1", "1.0", "1::double", "2", "1::bigint"),
    "n * @"    -> Seq("1", "1.0", "1.00", "-1.0"),
    "k @ null" -> Seq("is", "is not"),
    "coalesce(@, 'z')"                        -> Seq("nullif(s, 'a b')", "nullif(s, 'a  b')", "s"),
    "coalesce(nullif(k, 1), @)"               -> Seq("1", "2", "0"),
    "case when k @ then 'x' else 'y' end"     -> Seq("= 1", "= 2", "> 1"),
    "case when k = 1 then '@' else 'y' end"   -> Seq("x", "x ", "y"),
    "case when k = 1 then 1 @ end"            -> Seq("", "else 0", "else 1"),
    "case when k > 0 then '@'::double end"    -> Seq("0.0", "-0.0", "1.0"),
    "case when k > 0 then [@] end"            -> Seq("1", "'1'", "1::double", "1::bigint", "1, 2"),
    "map {'@': k}"                            -> Seq("a", "b"),
    "xs[@]"                                   -> Seq("1", "2"),
    "list_contains(xs, @)"                    -> Seq("1", "3"),
    "list_transform(xs, lambda y: y + @)"     -> Seq("1", "2", "1.5"),
    "list_transform(xs, lambda y: y @ 2)"     -> Seq("+", "-", "*"),
    "list_filter(xs, lambda y: y @ 1)"        -> Seq(">", ">=", "="),
    "list_reduce([1, k], lambda a, b: a @ b)" -> Seq("+", "-", "*"),
    "list_sort(xs, '@')"                      -> Seq("asc", "desc"),
    "substring(s, @)"                         -> Seq("1, 2", "2, 2", "1, 3", "2"),
    "lpad(s, @)"                              -> Seq("5, '*'", "5, '#'", "6, '*'"),
    "split_part(s, ' ', @)"                   -> Seq("1", "2", "3"),
    "regexp_replace(s, 'a', 'b'@)"            -> Seq("", ", 'g'", ", 'i'"),
    "regexp_matches(s, '@')"                  -> Seq("^a", "b$", "^a b"),
    "printf('@', k)"                          -> Seq("%d", "%05d", "%d "),
    "trim(s@)"                                -> Seq("", ", 'a'", ", 'b'"),
    "wv:(k, s) in (from [[@]] as u(a, b) select a, b)" -> Seq("1, 'a b'", "2, 'a  b'", "1, 'a  b'"),
    "wv:(k, s) @ (from [[1, 'a b']] as u(a, b) select a, b)" -> Seq("in", "not in"),
    "wv:{@: k}"                                              -> Seq("a", "b"),
    "concat(s, '@')"                                         -> Seq("x", "x ", "y"),
    "ts at time zone '@'"                                    -> Seq("UTC", "Asia/Tokyo")
  )

  test("tell the bound forms of SQL near misses apart, and match each bound again") {
    var pairs     = 0
    var differing = 0
    var rebound   = 0
    val errors    = Seq.newBuilder[String]
    val skipped   = Seq.newBuilder[String]
    val log       = IdDisagreements()
    for (form, choices) <- forms do
      val bound = choices
        .map(c => form.replace("@", c))
        .flatMap { e =>
          try
            val a = bind(e)
            val b = bind(e)
            rebound += 1
            if a.id != b.id || a.id.hashCode != b.id.hashCode then
              errors += s"bound again, other id: ${e}: ${a} / ${b}"
            Some((e, a, rows(e)))
          catch
            case x: Exception =>
              skipped += s"${e}: ${x.getMessage.takeWhile(_ != '\n').take(100)}"
              None
        }
      for
        i <- bound.indices
        j <- 0 until i
      do
        val (ea, a, va) = bound(i)
        val (eb, b, vb) = bound(j)
        pairs += 1
        log.add(a, b)
        if va != vb then
          differing += 1
          if a.id == b.id then
            errors += s"one id, other values: ${ea} / ${eb}: ${a}"
    end for
    info(
      s"${rebound} expressions bound twice, ${pairs} pairs compared (${differing} with other values)"
    )
    log.summary.foreach(s => info(s))
    errors.result() shouldBe Nil
    log.failures shouldBe Nil
    skipped.result() shouldBe Nil
    (rebound >= 170) shouldBe true
    (differing >= 200) shouldBe true
  }

  test("have no value id for a lambda or a tuple IN that reads a subquery or the clock") {
    def tuple = bind("wv:(k, s) in (from [[1, 'a b']] as u(a, b) select a, b)")
    tuple.id shouldBe tuple.id
    ValueId.of(tuple) shouldBe None
    def lambda = bind("list_transform(xs, lambda y: y + (select 1))")
    lambda.id shouldBe lambda.id
    ValueId.of(lambda) shouldBe None
    ValueId.of(bind("list_transform(xs, lambda y: random())")) shouldBe None
    // The clock of the query, which the text of a lambda doesn't identify
    for e <- Seq("current_timestamp", "now()", "current_date", "cast(current_timestamp as date)") do
      ValueId.of(bind(s"list_transform(xs, lambda y: ${e})")) shouldBe None
    ValueId.of(bind("list_transform(xs, lambda y: y + 1)")).isDefined shouldBe true
    ValueId.of(bind("random() + k")) shouldBe None
    bind("random() + k").id shouldBe bind("random() + k").id
  }

  test("cover every expression class of the engine") {
    val sources =
      Files
        .walk(Paths.get("wvlet-engine/src/main/scala"))
        .iterator()
        .asScala
        .filter(_.toString.endsWith(".scala"))
        .map(p => Files.readString(p))
        .toSeq
    // Each class that extends VExpr, by the last class named before
    val extending = "class (\\w+)|\\bextends VExpr\\b".r
    val found     = sources.flatMap { s =>
      var last = ""
      extending
        .findAllMatchIn(s)
        .flatMap { m =>
          if m.group(1) != null then
            last = m.group(1)
            None
          else
            Some(last)
        }
        .toSeq
    }
    info(s"${found.size} expression classes")
    found.sorted shouldBe
      (ExprSamples.oneOfEach.map(_.getClass.getSimpleName) ++ Seq("BuildKeyMatch", "Held")).sorted
  }

end EngineExprIdTest
