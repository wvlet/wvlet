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

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.DuckDB
import wvlet.lang.engine.generated.Ran
import wvlet.lang.engine.generated.Rows
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.nio.file.Files

/** A boolean compared with a number is 0 or 1, as in DuckDB */
class BooleanNumberTest extends UniTest:

  private val values =
    """(values (1, true, 0, 10::bigint, 1.5, 0.5::double), (2, false, 1, 1::bigint, 0.0, 1.0::double),
      |(3, null, 2, 0::bigint, 1.0, 0.0::double), (4, true, 1, null, null, null),
      |(5, false, 0, 1::bigint, 1.0, 2.0::double)) t(id, p, i, l, d, f)""".stripMargin

  private val dir  = Files.createTempDirectory("boolean-number")
  private val file = dir.resolve("t.parquet").toString

  override def afterAll: Unit = FileSystem.deleteRecursively(IOPath.parse(dir.toString))

  private def duckdb(sql: String): Either[String, Rows] =
    val conn = DuckDB.connect()
    try
      DifferentialRunner.duckdb(conn, sql, 10000) match
        case Ran.Ok(r) =>
          Right(r)
        case other =>
          Left(other.toString)
    finally conn.close()

  private def write(): Unit =
    val conn = DuckDB.connect()
    val s    = conn.createStatement()
    try
      s.execute(
        s"""copy (select k::int as id, case when k % 5 = 0 then null else k % 3 = 0 end as p,
           |  (k % 4)::int as i, case when k % 7 = 0 then null else (k % 3)::bigint end as l,
           |  (k % 3)::decimal(4,1) as d, (k % 5)::double / 2 as f
           |  from range(6000) r(k) order by k) to '${file}' (format parquet, row_group_size 2048)"""
          .stripMargin
      )
    finally
      s.close()
      conn.close()

  write()

  private def show(r: Rows): (Seq[String], Seq[Option[String]]) =
    (r.rows.map(_.mkString(" | ")).sorted.toList, r.types.toList)

  private def engine(sql: String, o: OptimizerOptions): Rows =
    val unit = CompilationUnit.fromSqlString(sql)
    val r    = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
      .compileSingleUnit(unit)
    r.failureReport.headOption.foreach((_, e) => throw e)
    given Context = r.context
    val engine    = WvletEngine(optimizer = o)
    engine.catalog.register(wvlet.lang.engine.catalog.ParquetSource("pq", file))
    val rel = GenSQL.expand(EngineTPCHBench.queryOf(unit).get, r.context)
    DifferentialRunner.engineRows(engine.execute(rel))

  private val options = Seq(
    "on"  -> OptimizerOptions(),
    "off" -> OptimizerOptions(disabled = Optimization.values.toSet)
  )

  private val numbers = Seq("i", "l", "d", "f")

  private val queries =
    numbers.flatMap { n =>
      Seq("=", "<>", "<", "<=", ">", ">=").flatMap { o =>
        Seq(s"select id from t where p ${o} ${n}", s"select id, ${n} ${o} p as x from t")
      } ++
        Seq(
          s"select id from t where p in (select ${n} from t where ${n} is not null)",
          s"select id from t where p not in (select ${n} from t where ${n} is not null)",
          s"select id from t where p not in (select ${n} from t)",
          s"select id from t where p not in (select ${n} from t where ${n} > 1)",
          s"select id from t where ${n} in (select p from t)",
          s"select id from t where ${n} not in (select p from t where p is not null)",
          s"select id from t where ${n} not in (select p from t)",
          s"select id, p in (select ${n} from t where ${n} is not null) as x from t where id < 50",
          s"select id from t where id < 20 and exists (select 1 from t u where u.${n} = t.p)",
          s"select id from t where id < 20 and not exists (select 1 from t u where u.p = t.${n})",
          s"select id, p is distinct from ${n} as x from t",
          s"select id from t where id < 40 and p in (select u.${n} from t u where u.id = t.id)",
          s"select id from t where id < 40 and ${n} in (select u.p from t u where u.id < t.id + 2)",
          s"select id from t where id < 40 and p not in (select u.${n} from t u where u.id = t.id + 1)",
          s"select id from t where id < 40 and ${n} not in (select u.p from t u where u.id = t.id)",
          s"select id from t where id < 40 and id > (select min(u.id) from t u where u.p = t.${n})",
          s"select id, (select count(*) from t u where u.${n} = t.p) as x from t where id < 40",
          s"select id from t where p is not distinct from ${n}",
          s"select count(*) as c from (select * from t where id < 60) a join (select * from t) b on a.p = b.${n}",
          s"select count(*) as c, sum(b.id)::bigint as s from (select * from t where id < 60) a left join (select * from t) b on a.${n} = b.p",
          s"select id, p in (${n}, 7) as x from t",
          s"select id from t where p between 0 and ${n}"
        )
    } ++
      Seq("0", "1", "2", "-1", "0.5", "1.0", "1.0::double", "0.5::double", "10000000000").flatMap {
        k =>
          Seq("=", "<>", "<", "<=", ">", ">=").map(o => s"select id from t where p ${o} ${k}") ++
            Seq(
              s"select id from t where ${k} = p",
              s"select id from t where p in (${k}, 7)",
              s"select id from t where p not in (${k}, 7)",
              s"select id from t where p between 0 and ${k}"
            )
      } ++
      Seq(
        "select count(*) as c, count(a.p) as l, count(b.i) as r from (select * from t where id < 60) a right join (select * from t where id < 90) b on a.p = b.i",
        "select count(*) as c, count(a.p) as l, count(b.i) as r from (select * from t where id < 60) a full join (select * from t where id < 90) b on a.p = b.i",
        "select count(*) as c from (select * from t where id < 60) a join (select * from t where id < 60) b on a.p < b.i",
        "select count(*) as c, count(b.id) as r from (select * from t where id < 60) a left join (select * from t where id < 60) b on a.id = b.id and a.p >= b.i",
        "select count(*) as c from (select p as k from t where id < 60) a join (select i as k from t where id < 60) b using (k)",
        "select a.id, b.id as bid from (select * from t where id < 60) a asof join (select * from t where id < 60) b on a.p = b.i and a.id >= b.id",
        "select id, case p when 1 then 'a' when 0 then 'b' else 'c' end as x from t",
        "select id from t where i in (true, false)",
        "select id from t where i not in (true)",
        "select id from t where i = true",
        "select id from t where i <> false and l = true",
        "select id from t where p in (0, true, null)",
        "select p, count(*) as c from t where p = 1 group by p",
        "select p, count(*) as c from t where p in (select i from t group by i having count(*) > 1) group by p",
        "select p, i, count(*) as c from t where p in (select i from (select p, i, count(*) as c from t group by p, i) s group by i having sum(c) > 1) group by p, i",
        "select i, p, count(*) as c from t where i in (select p from (select p, i, count(*) as c from t group by p, i) s where c > 1) group by i, p",
        "select p, i, count(*) as c from t where p in (select max(i) - 2 from t group by p, i) group by p, i"
      )

  private val sources = Seq("values" -> values, "parquet" -> "pq")

  // `from t`, and `from t u` under the alias u
  private def text(q: String, from: String): String =
    val relation = "from t( u)?\\b".r
    relation.replaceAllIn(
      q,
      m =>
        val alias = Option(m.group(1)).map(_.trim).getOrElse("t")
        val r     =
          if from == "pq" then
            s"from pq ${alias}"
          else
            s"from ${values.stripSuffix("t(id, p, i, l, d, f)")}${alias}(id, p, i, l, d, f)"
        java.util.regex.Matcher.quoteReplacement(r)
    )

  // DuckDB reads the file where the engine reads the table
  private def reference(q: String, from: String) = duckdb(
    text(q, from).replace("from pq", s"from '${file}'")
  )

  private val cases =
    for
      q         <- queries.distinct
      (s, from) <- sources
    yield (q, s, from, reference(q, from))

  cases.foreach { (q, source, from, expected) =>
    options.foreach { (name, o) =>
      expected match
        case Right(rows) =>
          test(s"should return DuckDB's rows: ${q} (${source}, optimizations ${name})") {
            val got =
              try
                show(engine(text(q, from), o)).toString
              catch
                case e: Exception =>
                  s"${e}"
            got shouldBe show(rows).toString
          }
        case Left(_) =>
          test(
            s"should compare 0 and 1 where DuckDB rejects it: ${q} (${source}, optimizations ${name})"
          ) {
            // An integer, as DuckDB has no comparison of a boolean with some numbers
            val number = """((?:\b\w\.)?)\bp\b""".r.replaceAllIn(q, "cast($1p as integer)")
            show(engine(text(q, from), o)) shouldBe reference(number, from).map(show).toOption.get
          }
    }
  }

  test("should compare rows with DuckDB in most cases, and only fractions otherwise") {
    def hasFraction(q: String) = "\\b[df]\\b|\\d\\.\\d".r.findFirstIn(q).isDefined
    val (accepted, rejected)   = cases.partition(_._4.isRight)
    rejected.map(_._1).filterNot(hasFraction) shouldBe Nil
    accepted.size > 2 * rejected.size shouldBe true
    accepted.count(_._4.toOption.get.rows.nonEmpty) > accepted.size / 2 shouldBe true
  }

  // A column of a boolean and an integer is an integer, as in DuckDB
  Seq[(String, (Seq[String], Option[String]))](
    "select true as x union all select 1" ->
      (Seq("(exact,1,integer)", "(exact,1,integer)"), Some("integer")),
    "select true as x intersect select 1" -> (Seq("(exact,1,integer)"), Some("integer")),
    "select case when id = 1 then p else i end as x from t where id < 3" ->
      (Seq("(exact,1,integer)", "(exact,1,integer)"), Some("integer")),
    "select cast(x as integer) + 1 as y from (select 1 as x union all select cast('2' as varchar)) s" ->
      (Seq("(exact,2,integer)", "(exact,3,integer)"), Some("integer")),
    "select try_cast(true as decimal(4,4)) is null as x" -> (Seq("boolean true"), Some("boolean")),
    "select p < cast(0.5 as decimal(38,38)) as x from t where id < 3" ->
      (Seq("boolean false", "boolean true"), Some("boolean"))
  ).foreach { (q, expected) =>
    options.foreach { (name, o) =>
      test(s"should keep the types of values: ${q} (optimizations ${name})") {
        show(engine(text(q, values), o)) shouldBe (expected._1.toList, List(expected._2))
      }
    }
  }

  // Wvlet only: the SQL parser has no tuples before IN
  options.foreach { (name, o) =>
    test(s"should match tuples with a boolean beside a number (optimizations ${name})") {
      val unit = CompilationUnit.fromWvletString(
        "from pq where id < 40 and (p, id) in (from pq select i, id) select id"
      )
      val engine = WvletEngine(optimizer = o)
      engine.catalog.register(wvlet.lang.engine.catalog.ParquetSource("pq", file))
      val r = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
        .compileSingleUnit(unit)
      given Context = r.context
      val rows      = DifferentialRunner.engineRows(
        engine.execute(GenSQL.expand(EngineTPCHBench.queryOf(unit).get, r.context))
      )
      val expected = duckdb(s"select id from '${file}' where id < 40 and p = i").toOption.get
      expected.rows.nonEmpty shouldBe true
      show(rows) shouldBe show(expected)
    }
  }

  test("should still reject true as a decimal without a digit for 1") {
    intercept[WvletLangException](
      engine("select cast(true as decimal(1,1)) as x", OptimizerOptions())
    )
  }

end BooleanNumberTest
