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
package wvlet.lang.embedded

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.math.MathContext
import java.sql.DriverManager
import scala.util.Using

/** [[WvletEmbed]]: the public API for running Wvlet queries in-process */
class WvletEmbedTest extends UniTest:
  private val tpchData   = "spec/tpch/data"
  private val tpchTables = Seq(
    "customer",
    "lineitem",
    "nation",
    "orders",
    "part",
    "partsupp",
    "region",
    "supplier"
  )

  private def withEngine[A](body: WvletEmbed => A): A = Using.resource(WvletEmbed.open())(body)

  test("should run a query over inline rows") {
    withEngine { engine =>
      val r = engine.query("""from [[1, 'a'], [2, 'b'], [3, 'c']] as t(id, name)
                             |where id >= 2
                             |select id, name""".stripMargin)
      r.columns shouldBe
        IndexedSeq(WvletEmbedColumn("id", "int"), WvletEmbedColumn("name", "string"))
      r.rowCount shouldBe 2
      r.rows shouldBe IndexedSeq(IndexedSeq(2L, "b"), IndexedSeq(3L, "c"))
      r.get(1, 1) shouldBe "c"
    }
  }

  test("should keep columns of the same name") {
    withEngine { engine =>
      val r = engine.query("from [[1, 2]] as t(a, b) select a, b as a")
      r.columns.map(_.name) shouldBe IndexedSeq("a", "a")
      r.rows shouldBe IndexedSeq(IndexedSeq(1L, 2L))
    }
  }

  test("should return the result as JSON") {
    withEngine { engine =>
      val r = engine.query("from [[1, 'a', null]] as t(id, name, v) select id, name, v")
      r.toJson shouldContain """"rows":[[1,"a",null]]"""
      r.toJson shouldContain """{"name":"id","type":"int"}"""
    }
  }

  test("should write NaN and infinity as strings in JSON") {
    Using.resource(WvletEmbed.open()) { engine =>
      val r = engine.query("""select 'NaN'::double as a, '-Infinity'::double as b, 1.5::double as c,
          |  ['Infinity'::double, null] as d, {x: 'NaN'::double} as e""".stripMargin)
      r.toJson shouldContain """"rows":[["NaN","-Infinity",1.5,["Infinity",null],{"x":"NaN"}]]"""
    }
  }

  test("should type models over Parquet files at compile time") {
    withEngine { engine =>
      engine.query(s"model nation = { from '${tpchData}/nation.parquet' }").rowCount shouldBe 0
      val r = engine.query("from nation where n_regionkey = 0 select n_name order by n_name")
      r.rows.map(_.head) shouldBe
        IndexedSeq("ALGERIA", "ETHIOPIA", "KENYA", "MOROCCO", "MOZAMBIQUE")
      val e = intercept[WvletLangException] {
        engine.query("from nation select no_such_column")
      }
      e.statusCode shouldBe StatusCode.COLUMN_NOT_FOUND
    }
  }

  test("should resolve relative paths against the base folder") {
    Using.resource(WvletEmbed.open(tpchData)) { engine =>
      engine.query("model region = { from 'region.parquet' }")
      engine.query("from region agg _.count as n").rows shouldBe IndexedSeq(IndexedSeq(5L))
      engine.query("from 'nation.parquet' agg _.count as n").rows shouldBe
        IndexedSeq(IndexedSeq(25L))
    }
  }

  test("should replace a definition by a later one of the same name") {
    withEngine { engine =>
      engine.query("model m = { from [[1], [2]] as t(x) }")
      engine.query("from m agg _.count as n").rows shouldBe IndexedSeq(IndexedSeq(2L))
      engine.query("model m = { from [[1], [2], [3]] as t(x) }")
      engine.query("from m agg _.count as n").rows shouldBe IndexedSeq(IndexedSeq(3L))
      // Within the call that redefines it, too
      engine.query("model m = { from [[1]] as t(x) }\nfrom m agg _.count as n").rows shouldBe
        IndexedSeq(IndexedSeq(1L))
    }
  }

  test("should type the models that read a replaced definition again") {
    withEngine { engine =>
      engine.query("model a = { select '1' as x, '2' as y }")
      engine.query("model d = { from a select x + y as z }")
      engine.query("from d").rows shouldBe IndexedSeq(IndexedSeq("12"))
      engine.query("model a = { select 1 as x, 2 as y }")
      engine.query("from d").rows.map(_.map(_.toString)) shouldBe IndexedSeq(IndexedSeq("3"))
      // A failed call changes nothing
      intercept[WvletLangException] {
        engine.query("model a = { select '1' as x, '2' as y }\nfrom no_such_table")
      }
      engine.query("from d").rows.map(_.map(_.toString)) shouldBe IndexedSeq(IndexedSeq("3"))
    }
  }

  test("should keep defs that start with a query operator, and package names") {
    withEngine { engine =>
      engine.query("def big = where x > 1")
      engine.query("from [[1], [2], [3]] as t(x) apply big | agg _.count as n").rows shouldBe
        IndexedSeq(IndexedSeq(2L))
      engine.query("package p\nmodel pm = { select 1 as a }")
      // The model stays in package p, so the default package doesn't see it
      intercept[WvletLangException] {
        engine.query("from pm")
      }
    }
  }

  test("should keep no definitions of a failed call") {
    withEngine { engine =>
      engine.query("model m = { from [[1], [2]] as t(x) }")
      intercept[WvletLangException] {
        engine.query(
          "model m = { from [[1]] as t(x) }\nmodel other = { select 1 as a }\nfrom [[1]] as t(a)\ntest _.rows should be [[2]]"
        )
      }.statusCode shouldBe StatusCode.TEST_FAILED
      engine.query("from m agg _.count as n").rows shouldBe IndexedSeq(IndexedSeq(2L))
      intercept[WvletLangException] {
        engine.query("from other")
      }
    }
  }

  test("should fail only the queries that use a broken definition") {
    withEngine { engine =>
      engine.query("model broken = { from no_such_table }")
      engine.query("select 1 as a").rows shouldBe IndexedSeq(IndexedSeq(1L))
      intercept[WvletLangException] {
        engine.query("from broken")
      }
    }
  }

  test("should not share definitions between engines") {
    withEngine { e1 =>
      withEngine { e2 =>
        e1.query("model m = { select 1 as a }")
        e1.query("from m").rows shouldBe IndexedSeq(IndexedSeq(1L))
        intercept[WvletLangException] {
          e2.query("from m")
        }
      }
    }
  }

  test("should keep tables saved by earlier queries") {
    withEngine { engine =>
      engine.query("from [[1, 10], [2, 20]] as t(id, v) save to saved_t").rowCount shouldBe 0
      engine.query("from saved_t agg _.sum(v) as total").rows shouldBe IndexedSeq(IndexedSeq(30L))
    }
  }

  test("should return the last query's rows of several statements") {
    withEngine { engine =>
      val r = engine.query("""from [[1]] as t(a)
                             |test _.rows should be [[1]]
                             |
                             |from [[2]] as t(b)""".stripMargin)
      r.columns.map(_.name) shouldBe IndexedSeq("b")
      r.rows shouldBe IndexedSeq(IndexedSeq(2L))
    }
  }

  test("should report failed tests and syntax errors") {
    withEngine { engine =>
      intercept[WvletLangException] {
        engine.query("from [[1]] as t(a)\ntest _.rows should be [[2]]")
      }.statusCode shouldBe StatusCode.TEST_FAILED
      intercept[WvletLangException] {
        engine.query("from [[1]] as t(a) select a +")
      }.statusCode.isUserError shouldBe true
    }
  }

  test("should reject calls after close") {
    val engine = WvletEmbed.open()
    engine.close()
    intercept[WvletLangException] {
      engine.query("from [[1]] as t(a)")
    }.statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  test("should be callable from Java") {
    WvletEmbedJavaUsage.countRegions(tpchData) shouldBe 5L
  }

  // Numbers compare at 10 significant digits: avg(double) differs from DuckDB's in the last digits
  private def normalize(v: Any): String =
    Option(v).map(_.toString) match
      case None =>
        "null"
      case Some(s) =>
        try
          BigDecimal(s).round(MathContext(10)).bigDecimal.stripTrailingZeros.toPlainString
        catch
          case _: NumberFormatException =>
            s

  private def duckdbRows(sql: String): Seq[Seq[String]] =
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { conn =>
      Using.resource(conn.createStatement()) { stmt =>
        tpchTables.foreach { t =>
          stmt.execute(s"create view ${t} as select * from '${tpchData}/${t}.parquet'")
        }
        Using.resource(stmt.executeQuery(sql)) { rs =>
          val n = rs.getMetaData.getColumnCount
          Iterator
            .continually(rs.next())
            .takeWhile(identity)
            .map(_ => (1 to n).map(i => normalize(rs.getString(i))))
            .toList
        }
      }
    }

  private def duckdbSQL(query: String): String =
    val compiler = Compiler(
      CompilerOptions(
        sourceFolders = Nil,
        workEnv = WorkEnv(".", logLevel = LogLevel.WARN),
        dbType = DBType.DuckDB
      )
    )
    val unit   = CompilationUnit.fromWvletString(query)
    val result = compiler.compileSingleUnit(unit)
    if result.hasFailures then
      throw result.failureException
    GenSQL.generateSQL(unit)(using result.context)

  test("should return the same rows as DuckDB for TPC-H queries") {
    withEngine { engine =>
      engine.query(
        tpchTables.map(t => s"model ${t} = { from '${tpchData}/${t}.parquet' }").mkString("\n")
      )
      Seq("q1", "q3", "q5", "q6", "q10", "q12", "q14", "q18").foreach { q =>
        val query    = SourceIO.readAsString(s"spec/tpch/${q}.wv")
        val actual   = engine.query(query).rows.map(_.map(normalize))
        val expected = duckdbRows(duckdbSQL(query))
        actual.nonEmpty shouldBe true
        actual.sortBy(_.mkString("\t")) shouldBe expected.sortBy(_.mkString("\t"))
      }
    }
  }

  test("should keep the variants of a def for several engines") {
    withEngine { engine =>
      engine.query("def tag = add 'generic' as t\ndef tag in trino = add 'trino' as t")
      def tagged = engine.query("from [[1]] as r(x) apply tag").rows.map(_(1))
      tagged shouldBe IndexedSeq("generic")
      // A later call replaces the variant of its engines only
      engine.query("def tag in trino = add 'trino2' as t")
      tagged shouldBe IndexedSeq("generic")
      engine.query("def tag = add 'other' as t")
      tagged shouldBe IndexedSeq("other")
      // The other variants also apply within the call, and to the models that it types again
      engine.query("model tagged_rows = { from [[1]] as r(x) apply tag }")
      engine.query("def tag in trino = add 'trino3' as t\nfrom tagged_rows").rows.map(_(1)) shouldBe
        IndexedSeq("other")
      engine.query("from tagged_rows").rows.map(_(1)) shouldBe IndexedSeq("other")
      val e = intercept[WvletLangException](
        engine.query("def tag in trino = add 'trino4' as t\nfrom no_such_table")
      )
      e.sourceLocation.position.line shouldBe 2
    }
  }

  test("should keep overloads of a def") {
    withEngine { engine =>
      engine.query("def total(a: int): int = a\ndef total(a: int, b: int): int = a + b")
      engine.query("select total(1) as x, total(1, 2) as y").rows.map(_.map(_.toString)) shouldBe
        IndexedSeq(IndexedSeq("1", "3"))
    }
  }

  test("should keep a type and the mappings of the same name") {
    withEngine { engine =>
      engine.query("type job_run = { id: int }")
      engine.query("""extend job_run as interval[int] = {
          |  def interval_start = s
          |  def interval_end = e
          |}""".stripMargin)
      engine.query("""extend job_run as edge[int] = {
          |  def edge_src = s
          |  def edge_dst = e
          |}""".stripMargin)
      val runs = "from [[1, 2], [2, 3]] as t(s, e) cast as job_run"
      engine.query(s"${runs} apply interval_depth").rows.nonEmpty shouldBe true
      engine.query(s"${runs} apply connected_components").rows.nonEmpty shouldBe true
    }
  }

end WvletEmbedTest
