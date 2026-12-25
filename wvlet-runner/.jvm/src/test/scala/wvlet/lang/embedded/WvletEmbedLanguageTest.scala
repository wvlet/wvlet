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
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import scala.jdk.CollectionConverters.*
import scala.util.Using
import scala.util.control.NonFatal

/** SQL, Wvlet, and auto-detected query text on [[WvletEmbed]], and its information_schema */
class WvletEmbedLanguageTest extends UniTest:
  private def withEngine[A](body: WvletEmbed => A): A =
    Using.resource(WvletEmbed.open("spec/tpch/data"))(body)

  private def rows(e: WvletEmbed, text: String): Seq[Seq[Any]] =
    e.query(text, QueryLanguage.Auto).rows

  test("should run SQL that sees saved tables and models of earlier Wvlet calls") {
    withEngine { e =>
      e.query("from 'nation.parquet' save to nation")
      e.query("model region = { from 'region.parquet' }")
      e.query(
          "SELECT n_name FROM nation WHERE n_regionkey = 0 ORDER BY n_name LIMIT 2",
          QueryLanguage.Sql
        )
        .rows shouldBe IndexedSeq(IndexedSeq("ALGERIA"), IndexedSeq("ETHIOPIA"))
      e.query("select count(*) as n from region", QueryLanguage.Sql).rows shouldBe
        IndexedSeq(IndexedSeq(5L))
    }
  }

  test("should run lowercase select-from text as SQL in auto mode") {
    withEngine { e =>
      e.query("from 'nation.parquet' save to nation")
      // The Wvlet parser would split this into `select n_name` and `from nation …`
      rows(e, "select n_name from nation where n_nationkey = 1") shouldBe Seq(Seq("ARGENTINA"))
    }
  }

  test("should run Wvlet text in auto mode and keep its definitions") {
    withEngine { e =>
      rows(e, "model r = { from 'region.parquet' }") shouldBe Seq.empty
      rows(e, "from r agg _.count as n") shouldBe Seq(Seq(5L))
      rows(e, "SELECT count(*) AS n FROM r") shouldBe Seq(Seq(5L))
    }
  }

  test("should report the error of the language the text starts with") {
    withEngine { e =>
      val wv = intercept[WvletLangException](e.query("from nation where", QueryLanguage.Auto))
      wv.statusCode shouldBe StatusCode.SYNTAX_ERROR
      WvletEmbed.looksLikeWvlet("-- note\nfrom nation where") shouldBe true
      WvletEmbed.looksLikeWvlet("SELECT FROM WHERE") shouldBe false
      WvletEmbed.looksLikeWvlet("FROM t") shouldBe false
      WvletEmbed.looksLikeWvlet("---\nOrders by day\n---\nmodel m = {") shouldBe true
      intercept[WvletLangException](e.query("SELECT FROM WHERE", QueryLanguage.Auto))
        .statusCode shouldBe StatusCode.SYNTAX_ERROR
    }
  }

  test("should keep no definitions of SQL text") {
    withEngine { e =>
      e.query("model r = { from 'region.parquet' }")
      e.query("select * from r", QueryLanguage.Sql)
      e.query("from r agg _.count as n").rows shouldBe IndexedSeq(IndexedSeq(5L))
    }
  }

  test("should list saved tables and models in information_schema") {
    withEngine { e =>
      e.query("from 'nation.parquet' save to nation")
      e.query("model region_names = { from 'region.parquet' select r_regionkey, r_name }")
      rows(
        e,
        "select table_name, table_type from information_schema.tables order by table_name"
      ) shouldBe Seq(Seq("nation", "BASE TABLE"), Seq("region_names", "VIEW"))
      rows(
        e,
        """select column_name, ordinal_position, data_type from information_schema.columns
          |where table_name = 'region_names' order by ordinal_position""".stripMargin
      ) shouldBe Seq(Seq("r_regionkey", 1L, "int"), Seq("r_name", 2L, "string"))
      rows(
        e,
        "select count(*) from information_schema.columns where table_name = 'nation'"
      ) shouldBe Seq(Seq(4L))
    }
  }

  test("should update a model's view when the model is redefined") {
    withEngine { e =>
      e.query("model m = { from [[1]] as t(x) }")
      e.query("model m = { from [[1, 'a']] as t(x, y) }")
      rows(e, "select table_name from information_schema.tables") shouldBe Seq(Seq("m"))
      rows(e, "select column_name from information_schema.columns where table_name = 'm'") shouldBe
        Seq(Seq("x"), Seq("y"))
    }
  }

  test("should resolve tables qualified by the memory catalog") {
    withEngine { e =>
      e.query("from 'nation.parquet' save to nation")
      rows(e, "select count(*) from memory.main.nation") shouldBe Seq(Seq(25L))
      rows(e, "select count(*) from \"memory\".\"main\".\"nation\"") shouldBe Seq(Seq(25L))
      rows(e, "select count(*) from main.nation") shouldBe Seq(Seq(25L))
    }
  }

  test("should run spec queries as their own language in auto mode") {
    // Every SQL spec parses as SQL. A Wvlet spec the SQL parser also accepts must mean the same
    // query in both languages, so it gives the same rows either way
    def files(dir: String, ext: String): Seq[String] =
      Using.resource(Files.walk(Paths.get(dir)))(
        _.iterator().asScala.map(_.toString).filter(_.endsWith(ext)).toSeq.sorted
      )
    def parses(text: String, unit: String => CompilationUnit): Boolean =
      try
        ParserPhase.parseOnly(unit(text), isContextUnit = false)
        true
      catch
        case NonFatal(_) =>
          false
    // `*-unsupported.sql` holds forms the SQL parser rejects on purpose
    val sqlFiles = Seq("spec/sql/basic", "spec/sql/tpc-h", "spec/sql/tpc-ds")
      .flatMap(files(_, ".sql"))
      .filterNot(_.endsWith("-unsupported.sql"))
    val notSql = sqlFiles.filterNot(f =>
      parses(Files.readString(Paths.get(f)), CompilationUnit.fromSqlString)
    )
    notSql shouldBe Seq.empty
    def isSql(text: String): Boolean =
      WvletEmbed.parse(text, QueryLanguage.Auto)._1.sourceFile.isSQL
    // Every Wvlet spec is Wvlet, also those the SQL parser accepts (`select s"${x}"`)
    val notWvlet = Seq("spec/basic", "spec/tpch", "spec/tpcds")
      .flatMap(files(_, ".wv"))
      .filter(f => isSql(Files.readString(Paths.get(f))))
    notWvlet shouldBe Seq.empty
    // A SQL spec taken as Wvlet means the same query in both languages
    sqlFiles
      .filterNot(f => isSql(Files.readString(Paths.get(f))))
      .foreach { f =>
        val text = Files.readString(Paths.get(f))
        withEngine { e =>
          (f, e.query(text, QueryLanguage.Auto).rows) shouldBe
            (f, e.query(text, QueryLanguage.Sql).rows)
        }
      }
  }

end WvletEmbedLanguageTest
