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
package wvlet.lang.engine.fuzz

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.QueryErrors
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.exec.MemoryContext
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.InvalidPathException
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters.*

/**
  * Any query that reads and computes must end in rows or an error for its author on the engine,
  * soon, and leave nothing behind. See design/testing.md
  */
class QueryFuzzTest extends UniTest:
  override protected def fuzzConfig = super
    .fuzzConfig
    .withSeed(1)
    .withCorpusDir("wvlet-engine/src/test/resources/fuzz")

  private val survival        = QuerySurvival()
  override def afterAll: Unit = survival.close()

  private def specs(extension: String): List[String] =
    val files = Files.walk(Path.of("spec"))
    try files
        .iterator()
        .asScala
        .filter(p => p.toString.endsWith(extension) && Files.size(p) < 3000)
        .toList
        .sorted
        .map(p => Files.readString(p))
    finally files.close()

  private def words(texts: Seq[String]): Seq[String] = texts
    .flatMap(_.split("[^A-Za-z_]+"))
    .filter(_.length > 1)
    .groupBy(identity)
    .toSeq
    .sortBy((w, uses) => (-uses.size, w))
    .take(300)
    .map(_._1)

  private val executed = AtomicInteger()

  private def survives(text: String, isSQL: Boolean): Unit =
    // Some are stopped in the middle
    val stopAfter =
      if text.hashCode % 16 == 0 then
        1L
      else
        3000L
    survival.run(text, isSQL, stopAfter) match
      case Ending.Crashed(kind, e) =>
        throw IllegalStateException(s"${kind}: ${e.getMessage}\n${text}", e)
      case Ending.Rows(_) | Ending.Rejected(_) | Ending.Stopped =>
        executed.incrementAndGet()
      case _ =>
        ()

  /** Fails when too few inputs reach the engine, as the target would then prove nothing */
  private def reaching(atLeast: Int)(target: => Unit): Unit =
    executed.set(0)
    target
    debug(s"${executed.get()} queries ran")
    executed.get() >= atLeast shouldBe true

  test("should tell a crash from an error for the author of the query") {
    Seq(
      MatchError(1),
      StackOverflowError(),
      StatusCode.INTERNAL_ERROR.newException("x"),
      StatusCode.SYNTAX_ERROR.newException("x", java.util.NoSuchElementException("None.get"))
    ).filterNot(QuerySurvival.isCrash(_)) shouldBe Nil
    QuerySurvival.isCrash(StatusCode.SYNTAX_ERROR.newException("x")) shouldBe false
  }

  test("should not call a path that no file can have a bug of the engine") {
    val e = QueryErrors.of(MemoryContext.NoOp, InvalidPathException("a\u0000", "Nul character"))
    QuerySurvival.isCrash(e) shouldBe false
  }

  test("should survive changed .wv queries") {
    val seeds = specs(".wv").filter(s => survival.run(s, isSQL = false).isInstanceOf[Ending.Rows])
    debug(s"${seeds.size} seeds")
    reaching(atLeast = 100) {
      fuzzString("query-wv")
        .withSeeds(seeds*)
        .withDictionary(words(seeds)*)(survives(_, isSQL = false))
    }
  }

  test("should survive queries that call functions with odd values") {
    reaching(atLeast = 100) {
      fuzzGen("query-odd", OddQueries.query)(survives(_, isSQL = true))
    }
  }

  // Queries that failed with an internal error, and the start of their message now, or none for rows
  private val fixed: Seq[(String, Option[String])] = Seq(
    "select * from (values (1, 2), (3)) as t(a, b)" -> Some("Every row must have the same number"),
    "select chr(2932896) as x"                      -> Some("Not a Unicode code point"),
    "select chr(-1) as x"                           -> Some("Not a Unicode code point"),
    "select '1' as x union all select cast('Infinity' as double) union all select 1.5" -> None,
    "select cast(d as decimal(38, 2)) as x from edge"           -> Some("Could not convert"),
    "select date_trunc(null, d) as x from edge"                 -> Some("requires a constant unit"),
    "select date_diff(null, d, d) as x from edge"               -> Some("requires a constant unit"),
    "select date_part(null, d) as x from edge"                  -> Some("requires a constant part"),
    "select date_add(null, 1, d) as x from edge"                -> Some("requires a constant unit"),
    "select date_sub(null, d, d) as x from edge"                -> Some("requires a constant part"),
    "select date_add('day', 1, 'x') as x from edge"             -> Some("Could not convert"),
    "select date_add('day', 1, k) as x from edge"               -> Some("needs a date"),
    "select date_add('day', 1, ks) as x from edge"              -> Some("needs a date"),
    "select date_add('hour', 1, b) as x from edge"              -> Some("needs a date"),
    "select date_add('day', 1, time '10:00:00') as x from edge" -> Some("needs a date"),
    "select date_add('day', 1, list_extract([t, null], 1)) as x from edge" -> None,
    "select date_add('hour', 1, date '2024-01-01') as x from edge"         -> None,
    "select date_add('day', 1, null) as x from edge"                       -> None,
    "select date_add('day', 1, '2024-01-01') as x from edge"               -> None,
    "select date_trunc('day', 2) as x from edge" -> Some("No function matches date_trunc"),
    "select stddev(count(*) over (order by k)) as x from edge" -> Some("can't take the result"),
    "select sum(row_number() over (order by k)) over (order by k) as x from edge" ->
      Some("can't take the result of another window"),
    "select regexp_extract(s, 'a', 1) as x from (values ('a')) as t(s)"  -> None,
    "select regexp_extract(s, 'a', 10) as x from (values ('a')) as t(s)" -> Some("has no group 10"),
    "select repeat([1, 2], 1000000000) as x"                             -> Some("makes lists of"),
    "select rpad('a', 2000000000, 'b') as x"                             -> Some("makes texts of"),
    "select repeat('ab', 1000000000) as x"                               -> Some("makes texts of"),
    "select k from edge where __wv_concat(cast(k as varchar))" -> Some("Could not convert"),
    "select k from none order by array_filter((mp <> k)[k], x -> (row_number() over (order by k) = 1))" ->
      None
  )

  test("should end queries that failed with internal errors in rows or a clear error") {
    survival.run(
      "def regexp_extract(x: string): string = x\nselect regexp_extract('a') as y",
      isSQL = false
    )
    survival.newSession()
    fixed.flatMap { (sql, message) =>
      (survival.run(sql, isSQL = true), message) match
        case (Ending.Rows(_), None) =>
          None
        case (Ending.Rejected(e), Some(m)) if e.getMessage.contains(m) =>
          None
        case (Ending.DoesNotCompile(e), Some(m)) if e.getMessage.contains(m) =>
          None
        case (other, _) =>
          Some(s"${sql}: ${other}")
    } shouldBe Nil
  }

  // Not a query, which would list every folder of the machine
  test("should name the source of a root folder") {
    val engine = WvletEngine(baseDir = "target")
    Seq("/", "\\").foreach(path => engine.engineFileSource(path).map(_.name) shouldBe Some(""))
  }

  test("should add hours to a time of day, which starts again at midnight") {
    survival.newSession()
    def rows(time: String) = survival.run(
      s"select k from edge where date_add('hour', 3, time '22:30:00') = time '${time}'",
      isSQL = true
    )
    (rows("01:30:00"), rows("01:31:00")) match
      case (Ending.Rows(found), Ending.Rows(none)) =>
        (found > 0) shouldBe true
        none shouldBe 0
      case other =>
        fail(other.toString)
  }

  test("should refuse an aggregate in a sort over a pivot") {
    survival.newSession()
    val q =
      """from 'books.json'
        |pivot on year in (1951, 1960)
        |group by author
        |agg _.count
        |order by _.count
        |order by `1951` desc""".stripMargin
    survival.run(q, isSQL = false) match
      case Ending.Rejected(e) =>
        e.getMessage shouldContain "Aggregate function count is not allowed here"
      case other =>
        fail(other.toString)
  }

end QueryFuzzTest
