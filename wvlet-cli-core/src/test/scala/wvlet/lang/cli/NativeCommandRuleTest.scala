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
package wvlet.lang.cli

import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

/** Which command lines the launcher of the JVM package gives to the native binary */
class NativeCommandRuleTest extends UniTest:

  // Not the user's plugins
  private val env = Map("WVLET_PLUGIN_DIR" -> "/nonexistent")

  private def withProject[A](files: (String, String)*)(f: String => A): A =
    if !FileSystem.isFile("/usr/share/zoneinfo/America/New_York") then
      skip("no time zone database on this machine")
    val dir = FileSystem.createTempDirectory("native-rule")
    try
      (("wvlet.json" -> """{"name": "rule"}""") +: files).foreach((name, text) =>
        FileSystem.writeString(IOPath.parse(s"${dir.path}/${name}"), text)
      )
      f(dir.path)
    finally
      FileSystem.deleteRecursively(dir)

  private val table = "model a with { materialized: 'table' } = { from [[1]] as t(x) }"

  private def reason(args: String*): Option[String] = NativeCommandRule.reasonForJvm(
    args.toArray,
    env
  )

  private def runReason(query: String): Option[String] =
    withProject("a.wv" -> table)(dir => reason("run", "-w", dir, query))

  private def buildReason(model: String): Option[String] =
    withProject("a.wv" -> model)(dir => reason("build", "-w", dir))

  test("should run the modeling commands of a plain project natively") {
    reason("init", "shop") shouldBe None
    withProject("a.wv" -> table) { dir =>
      reason("build", "-w", dir) shouldBe None
      reason("build", "-w", dir, "-s", "a+", "--dry-run") shouldBe None
      reason("run", "-w", dir, "from a") shouldBe None
      reason(
        "run",
        "-w",
        dir,
        "--format",
        "csv",
        "from a where x > 1 test _.size should be 0"
      ) shouldBe None
      reason("run", "-w", dir, "-f", "a.wv") shouldBe None
      // The work folder is `.`, and the path is absolute
      reason("run", "-f", s"${dir}/a.wv") shouldBe None
    }
    // What a build does with a view or an incremental model is the same on both
    buildReason("model v = { from [[1]] as t(x) }") shouldBe None
  }

  test("should leave every other command to the JVM") {
    List("server", "flow", "compile", "repl", "deploy", "version", "--help").foreach { c =>
      reason(c).isDefined shouldBe true
    }
    reason().isDefined shouldBe true
  }

  test("should leave command lines with an error, and help, to the JVM") {
    List(
      List("run"),
      List("run", "--bogus"),
      List("run", "select from where"),
      List("run", "-f", "nofile.wv"),
      List("run", "-f", "/dev/stdin"),
      List("build", "-Dwvlet.engine.spillThreshold=1"),
      List("build", "--help")
    ).foreach { args =>
      if reason(args*).isEmpty then
        fail(s"runs natively: ${args.mkString(" ")}")
    }
  }

  test("should leave other engines, servers, and script functions to the JVM") {
    withProject("a.wv" -> table) { dir =>
      List(
        List("build", "-w", dir, "-t", "duckdb"),
        List("build", "-w", dir, "--run-store", "sqlite"),
        List("build", "-w", dir, "--allow-udf-dir", dir),
        List("run", "-w", dir, "-t", "duckdb", "from a"),
        List("run", "-w", dir, "-t", "trino", "--host", "localhost", "from a"),
        List("run", "-w", dir, "--allow-udf-dir", dir, "from a"),
        List("-l", "debug", "run", "-w", dir, "from a")
      ).foreach { args =>
        if reason(args*).isEmpty then
          fail(s"runs natively: ${args.mkString(" ")}")
      }
      NativeCommandRule
        .reasonForJvm(Array("build", "-w", dir), env + ("WVLET_FLOW_STORE" -> "sqlite"))
        .isDefined shouldBe true
    }
  }

  test("should leave statements other than queries to the JVM") {
    List(
      "from a save to b",
      "from a append to b",
      "create table b (x: int)",
      "use schema s",
      "from 'https://example.com/a.csv'",
      "from 's3://bucket/a.parquet'",
      "from sql\"select 1\"",
      """select regexp_replace('ab', 'a(?=b)', '')""",
      """select regexp_like('aa', '(a)\1')""",
      """select regexp_like('aa', '(?<q>a)\k<q>')""",
      """select regexp_like('aa', '[a-z&&[^b]]')""",
      """select regexp_like('aa', '\p{IsAlphabetic}')""",
      "from tpch.sf100.lineitem",
      "select 'x'.normalize"
    ).foreach { q =>
      if runReason(q).isEmpty then
        fail(s"runs natively: ${q}")
    }
  }

  test("should leave models that need the flow executor to the JVM") {
    val body = "{ from [[1]] as t(x) }"
    buildReason(s"model a with { materialized: 'table', timeout: 5m } = ${body}").getOrElse(
      ""
    ) shouldContain "timeout"
    buildReason(s"model a with { materialized: 'table', engine: 'other' } = ${body}")
      .isDefined shouldBe true
    buildReason("model a = { from 's3://bucket/a.parquet' }").getOrElse("") shouldContain "a.wv"
    // A build doesn't run the flows of the project
    buildReason(s"${table}\nflow f = { stage s = { from a } }") shouldBe None
  }

  test("should check the values of variables, which replace their names later") {
    withProject(
      "wvlet.json" -> """{"name": "rule", "vars": {"pattern": "a(?=b)"}}""",
      "a.wv"       -> table
    ) { dir =>
      reason("run", "-w", dir, "select regexp_like('ab', var.pattern)").isDefined shouldBe true
      reason("build", "-w", dir).isDefined shouldBe true
    }
    withProject("a.wv" -> table) { dir =>
      reason("build", "-w", dir, "--var", "pattern=a(?=b)").isDefined shouldBe true
      reason("build", "-w", dir, "--var", "pattern=ab") shouldBe None
    }
  }

  test("should size only the files that a pattern can match") {
    withProject("a.wv" -> table, "b.csv" -> "x\n1\n") { dir =>
      FileSystem.createDirectory(IOPath.parse(s"${dir}/other"))
      val big  = IOPath.parse(s"${dir}/other/big.bin")
      val line = "1" * (1 << 20)
      (1 to 257).foreach(_ => FileSystem.appendString(big, line))
      reason("run", "-w", dir, "from '*.csv'") shouldBe None
      reason("run", "-w", dir, "from '**/*.csv'").getOrElse("") shouldContain "larger than"
    }
  }

  test("should leave large files to the JVM, also behind a pattern") {
    withProject("a.wv" -> table) { dir =>
      val csv = IOPath.parse(s"${dir}/data/big.csv")
      FileSystem.writeString(csv, "x\n1\n")
      reason("run", "-w", dir, "from 'data/big.csv'") shouldBe None
      val line = s"${"1" * 1023}\n" * 1024
      (1 to 257).foreach(_ => FileSystem.appendString(csv, line))
      List("data/big.csv", "data/*.csv", s"${dir}/data/big.csv").foreach { path =>
        reason("run", "-w", dir, s"from '${path}'").getOrElse("") shouldContain "larger than"
      }
      reason("run", "-w", dir, "from a") shouldBe None
    }
  }

  test("should find the GPU plugin in the folder that WVLET_HOME names") {
    withProject("a.wv" -> table) { dir =>
      def reasonIn(env: (String, String)*) = NativeCommandRule.reasonForJvm(
        Array("run", "-w", dir, "from a"),
        env.toMap
      )
      val home = s"${dir}/home"
      reasonIn("WVLET_HOME" -> home) shouldBe None
      FileSystem.createDirectory(IOPath.parse(s"${home}/plugins/gpu"))
      reasonIn("WVLET_HOME" -> home).getOrElse("") shouldContain "GPU plugin"
      reasonIn("WVLET_HOME" -> home, "WVLET_PLUGIN_DIR" -> "/nonexistent") shouldBe None
      reasonIn("WVLET_HOME" -> "conf").getOrElse("") shouldContain "must be an absolute path"
    }
  }

end NativeCommandRuleTest
