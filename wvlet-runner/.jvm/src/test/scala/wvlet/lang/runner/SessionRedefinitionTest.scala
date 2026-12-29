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
package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

/** A name that a session defines again means its newest definition, in every runner */
class SessionRedefinitionTest extends UniTest:

  private val app = ConnectorConfig(
    name = "app",
    `type` = "oltp",
    properties = Map(
      "ddl" -> "create table accounts (id bigint primary key, name text, balance bigint);"
    )
  )

  private def withRunner(name: String, files: Seq[(String, String)] = Nil)(
      body: ScriptRunner => Unit
  ): Unit =
    val dir = s"target/redefinition-test/${ULID.newULIDString}"
    FileSystem.createDirectoryIfNotExists(IOPath.parse(dir))
    files.foreach((file, text) => SourceIO.writeString(s"${dir}/${file}", text))
    val workEnv = WorkEnv(dir)
    if name == "shared" then
      val runner = PlanScriptRunner(workEnv, Profile.defaultWvletProfile, interactive = false)
      try body(runner)
      finally runner.close()
    else
      val engine   = ConnectorConfig(name = name, `type` = name)
      val profile  = Profile("dev", engine :: List(app).filter(_ => name == "wvlet"))
      val provider = ConnectorProvider(workEnv)
      val threads  = ThreadManager()
      val runner   = WvletScriptRunner(
        workEnv,
        WvletScriptRunnerConfig(
          interactive = false,
          profile = profile,
          catalog = None,
          schema = None,
          precompileSourcePaths = false
        ),
        QueryExecutor(provider, profile, workEnv),
        threads
      )
      try
        body(runner)
      finally
        runner.close()
        threads.close()
        provider.close()
    end if

  end withRunner

  extension (r: ScriptRunner)
    private def run(q: String): Seq[String] =
      val x = r.runStatement(QueryRequest(query = q))(using QueryProgressMonitor.noOp)
      x.getError.foreach(e => throw e)
      x.toTSV.linesIterator.filter(_.nonEmpty).toSeq.drop(1)

  private case class Session(name: String, statements: Seq[String], last: String, rows: String*)

  private val sessions = Seq(
    Session(
      "a named result",
      Seq("select 1 as x select as a", "select 2 as x select as a"),
      "from a",
      "2"
    ),
    Session(
      "a model",
      Seq("model c = { select 1 as x }", "model c = { select 2 as x }"),
      "from c",
      "2"
    ),
    Session(
      "a named result and a model of one name",
      Seq("model k = { select 1 as x }", "select 2 as x select as k"),
      "from k",
      "2"
    ),
    Session(
      "a function",
      Seq("def f(x: int): int = x + 1", "def f(x: int): int = x + 2"),
      "select f(1) as x",
      "3"
    ),
    Session(
      "a partial query",
      Seq("def p = where x = 1", "def p = where x = 2"),
      "from [[1], [2]] as t(x) | p",
      "2"
    ),
    Session(
      "a definition in the text that reads it",
      Seq("model c = { select 1 as x }"),
      "model c = { select 2 as x }\nfrom c",
      "2"
    ),
    Session(
      "a result named twice in one text",
      Nil,
      "select 1 as x select as a\nfrom a select x + 1 as x select as a\nfrom a",
      "2"
    ),
    Session(
      "a result made from the earlier one of the name",
      Seq(
        "select 1 as x select as a",
        "from a select x + 1 as x select as a",
        "from a select x + 1 as x select as a"
      ),
      "from a",
      "3"
    ),
    Session(
      "a result made from a table of the name",
      Seq("save to t1 { select 1 as x }", "from t1 select x + 1 as x select as t1"),
      "from t1",
      "2"
    ),
    Session(
      "a model that reads a redefined one",
      Seq(
        "model a = { select 1 as x }",
        "model d = { from a select x + 10 as x }",
        "from d",
        "model a = { select 2 as x }"
      ),
      "from d",
      "12"
    ),
    Session(
      "a model whose input has other types now",
      Seq(
        "model a = { select '1' as x, '2' as y }",
        "model d = { from a select x + y as z }",
        "model e = { from d }",
        "from e",
        "model a = { select 1 as x, 2 as y }"
      ),
      "from e select z + 1 as w",
      "4"
    ),
    Session(
      "a model whose input has other columns now",
      Seq(
        "model a = { select 1 as x }",
        "model d = { from a }",
        "from d",
        "model a = { select 'p' as y, 'q' as z }"
      ),
      "from d",
      "p\tq"
    ),
    Session(
      "a model that calls a redefined function",
      Seq(
        "def f(x: int): int = x + 1",
        "model d = { select f(1) as x }",
        "from d",
        "def f(x: int): int = x + 2"
      ),
      "from d",
      "3"
    ),
    Session(
      "a named result keeps the definitions it was made with",
      Seq(
        "model a = { select 1 as x }",
        "from a select x + 4 as x select as b",
        "from b select x + 1 as x select as r",
        "model a = { select 2 as x }",
        "select 9 as x select as b"
      ),
      "from r",
      "6"
    ),
    Session(
      "a model of the same name in another package",
      Seq(
        "model m = { select 1 as x }",
        "package p1\nmodel m = { select 2 as x }\nmodel q = { from m }"
      ),
      "from m",
      "1"
    ),
    Session(
      "a model in a package",
      Seq("package p1\nmodel m = { select 1 as x }", "package p1\nmodel m = { select 2 as x }"),
      "import p1\nfrom m",
      "2"
    ),
    Session(
      "a parameter named like a result",
      Seq(
        "select 1 as x select as t",
        "model a(t: any) = { from t select x + 1 as x }",
        "select 5 as x select as u"
      ),
      "from a(u)",
      "6"
    ),
    Session(
      "a parameter named like a later result",
      Seq(
        "model a(t: any) = { from t select x + 1 as x }",
        "select 5 as x select as t",
        "model t = { select 7 as x }"
      ),
      "from a(t)",
      "8"
    )
  )

  for
    runner <- Seq("wvlet", "duckdb", "shared")
    s      <- sessions
  do
    test(s"should find the newest definition on ${runner}: ${s.name}") {
      withRunner(runner) { r =>
        s.statements.foreach(r.run)
        r.run(s.last) shouldBe s.rows
      }
    }

  for runner <- Seq("wvlet", "duckdb", "shared") do
    test(s"should forget a definition that failed, on ${runner}") {
      withRunner(runner) { r =>
        intercept[Exception](r.run("from no_such_table select as b"))
        r.run("select 3 as x select as b") shouldBe Seq("3")
        r.run("from b") shouldBe Seq("3")

        r.run("model c = { from no_such_table }")
        intercept[Exception](r.run("from c"))
        r.run("model c = { select 4 as x }")
        r.run("from c") shouldBe Seq("4")
      }
    }

    test(s"should keep the earlier definition when the new one doesn't compile, on ${runner}") {
      withRunner(runner) { r =>
        r.run("model c = { select 1 as x }")
        r.run("model d = { from c select x + 10 as x }")
        intercept[Exception](r.run("model c = { from where ( }"))
        intercept[Exception](
          r.run("model c = { select 'a' as x }\nfrom [[[1]]] as t(xs) select xs.nosuch")
        )
        r.run("from c") shouldBe Seq("1")
        r.run("from d") shouldBe Seq("11")
      }
    }

    test(s"should fail only the queries of a model that a new definition broke, on ${runner}") {
      withRunner(runner) { r =>
        r.run("model a = { select 'p' as x }")
        r.run("model d = { from a select x.upper as y }")
        r.run("from d") shouldBe Seq("P")
        // An array has no method upper
        r.run("model a = { select ['p'] as x }")
        r.run("select 5 as x") shouldBe Seq("5")
        intercept[Exception](r.run("from d"))
        r.run("model a = { select 'q' as x }")
        r.run("from d") shouldBe Seq("Q")
      }
    }

    test(s"should report a model that reads itself, on ${runner}") {
      withRunner(runner) { r =>
        r.run("model a = { select 1 as x }")
        r.run("model a = { from a select x + 1 as x }")
        val e = intercept[WvletLangException](r.run("from a"))
        e.statusCode shouldBe StatusCode.RECURSIVE_MODEL_REFERENCE
        r.run("model a = { select 3 as x }")
        r.run("from a") shouldBe Seq("3")
      }
    }

    test(s"should find a definition of the session before those of files, on ${runner}") {
      val files = Seq(
        "00_first.wv" -> "model z = { select 1 as x }\n",
        "m.wv"        -> "model m = { select 1 as x }\nmodel d = { from m select x + 10 as x }\n",
        // The first file by name defines it, as before
        "n1.wv" -> "model dup = { select 1 as x }\n",
        "n2.wv" -> "model dup = { select 2 as x }\n"
      )
      withRunner(runner, files) { r =>
        r.run("from z") shouldBe Seq("1")
        r.run("from d") shouldBe Seq("11")
        r.run("from dup") shouldBe Seq("1")
        r.run("model z = { select 2 as x }")
        r.run("model m = { select 2 as x }")
        r.run("from z") shouldBe Seq("2")
        r.run("from d") shouldBe Seq("12")
        r.run("from dup") shouldBe Seq("1")
      }
    }
  end for

  test("should show the newest definition in show models") {
    withRunner("duckdb") { r =>
      r.run("model a = { select 1 as x }")
      r.run("model a(k: int) = { select k as x }")
      r.run("show models").filter(_.startsWith("a\t")).map(_.contains("k:int")) shouldBe Seq(true)
    }
  }

  test("should not run a cached plan of an earlier definition") {
    withRunner("wvlet") { r =>
      r.run(
        "append to app.accounts on id { from [[1, 'a', 1], [2, 'b', 2]] as t(id, name, balance) }"
      )
      Seq(1 -> "a", 2 -> "b", 1 -> "a").foreach { (id, name) =>
        r.run(s"from app.accounts where id = ${id} select name select as k") shouldBe Seq(name)
        r.run("from k") shouldBe Seq(name)
        r.run("from k") shouldBe Seq(name)
      }
    }
  }

  test("should not grow with the definitions of a name") {
    withRunner("wvlet") { runner =>
      val r                        = runner.asInstanceOf[WvletScriptRunner]
      def statements(i: Int): Unit =
        r.run(s"model m = { select ${i} as x }")
        r.run("from m select x + 1 as x select as a")
        r.run(s"select ${i} as x select as b")
        r.run("from a") shouldBe Seq(s"${i + 1}")
        r.run("from user_of_m") shouldBe Seq(s"${i}")
        intercept[Exception](r.run("model broken = { from where ( }"))
      r.run("model m = { select 0 as x }")
      r.run("model user_of_m = { from m }")
      (0 until 5).foreach(statements)
      val held = r.heldUnitCount
      (5 until 60).foreach(statements)
      r.heldUnitCount shouldBe held
    }
  }

end SessionRedefinitionTest
