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

  // Without them, that is the reason for every command
  private def needsTimeZones(): Unit =
    if !FileSystem.isFile("/usr/share/zoneinfo/America/New_York") then
      skip("no time zone database on this machine")

  private def withProject[A](files: (String, String)*)(f: String => A): A =
    needsTimeZones()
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

  // With room for 1 MB of files, so that the tests of the limit needn't write 256 MB
  private def reasonOverMegabyte(args: String*): Option[String] = NativeCommandRule.reasonForJvm(
    args.toArray,
    env,
    1L << 20
  )

  private def runReason(query: String): Option[String] =
    withProject("a.wv" -> table)(dir => reason("run", "-w", dir, query))

  private def buildReason(model: String): Option[String] =
    withProject("a.wv" -> model)(dir => reason("build", "-w", dir))

  // An error is a reason too, so each case names its own
  private def shouldNameReason(what: String, reason: Option[String], expected: String): Unit =
    if !reason.exists(_.contains(expected)) then
      fail(s"${what}: expected '${expected}' as the reason, but got ${reason}")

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
      shouldNameReason(c, reason(c), "only build, run, and init")
    }
    shouldNameReason("no command", reason(), "only build, run, and init")
  }

  test("should leave command lines with an error, and help, to the JVM") {
    needsTimeZones()
    List(
      List("run")                                      -> "has an error",
      List("run", "--bogus")                           -> "has an error",
      List("run", "select from where")                 -> "has an error",
      List("run", "-f", "nofile.wv")                   -> "not a regular file",
      List("run", "-f", "/dev/stdin")                  -> "not a regular file",
      List("build", "-Dwvlet.engine.spillThreshold=1") -> "property of the JVM",
      List("build", "--help")                          -> "runs no command"
    ).foreach { (args, expected) =>
      shouldNameReason(args.mkString(" "), reason(args*), expected)
    }
  }

  test("should leave other engines, servers, and script functions to the JVM") {
    withProject("a.wv" -> table) { dir =>
      List(
        List("build", "-w", dir, "-t", "duckdb")          -> "connects to duckdb",
        List("build", "-w", dir, "--run-store", "sqlite") -> "--run-store",
        List("build", "-w", dir, "--allow-udf-dir", dir)  -> "script functions",
        List("run", "-w", dir, "-t", "duckdb", "from a")  -> "connects to duckdb",
        List("run", "-w", dir, "-t", "trino", "--host", "localhost", "from a") ->
          "connects to trino",
        List("run", "-w", dir, "--allow-udf-dir", dir, "from a") -> "script functions",
        // The launcher looks at the first word only
        List("-l", "debug", "run", "-w", dir, "from a") -> "only build, run, and init",
        List("run", "-l", "debug", "-w", dir, "from a") -> "log settings"
      ).foreach { (args, expected) =>
        shouldNameReason(args.mkString(" "), reason(args*), expected)
      }
      shouldNameReason(
        "WVLET_FLOW_STORE",
        NativeCommandRule.reasonForJvm(
          Array("build", "-w", dir),
          env + ("WVLET_FLOW_STORE" -> "sqlite")
        ),
        "WVLET_FLOW_STORE"
      )
    }
  }

  test("should leave statements other than queries to the JVM") {
    List(
      "from a save to b"                                 -> "runs on the JVM",
      "from a append to b"                               -> "runs on the JVM",
      "create table b"                                   -> "statements run on the JVM",
      "use schema s"                                     -> "statements run on the JVM",
      "from 'https://example.com/a.csv'"                 -> "remote file",
      "from 's3://bucket/a.parquet'"                     -> "remote file",
      "from sql\"select 1\""                             -> "RawSQL runs on the JVM",
      """select regexp_replace('ab', 'a(?=b)', '')"""    -> "regular expression",
      """select regexp_like('aa', '(a)\1')"""            -> "regular expression",
      """select regexp_like('aa', '(?<q>a)\k<q>')"""     -> "regular expression",
      """select regexp_like('aa', '[a-z&&[^b]]')"""      -> "regular expression",
      """select regexp_like('aa', '\p{IsAlphabetic}')""" -> "regular expression",
      "from tpch.sf100.lineitem"                         -> "tables can be too large",
      "select 'x'.normalize"                             -> "normalize"
    ).foreach { (q, expected) =>
      shouldNameReason(q, runReason(q), expected)
    }
  }

  test("should leave models that need the flow executor to the JVM") {
    val body = "{ from [[1]] as t(x) }"
    buildReason(s"model a with { materialized: 'table', timeout: 5m } = ${body}").getOrElse(
      ""
    ) shouldContain "timeout"
    buildReason(s"model a with { materialized: 'table', engine: 'other' } = ${body}").getOrElse(
      ""
    ) shouldContain "engine"
    buildReason("model a = { from 's3://bucket/a.parquet' }").getOrElse("") shouldContain "a.wv"
    // A build doesn't run the flows of the project
    buildReason(s"${table}\nflow f = { stage s = { from a } }") shouldBe None
  }

  test("should check the values of variables, which replace their names later") {
    withProject(
      "wvlet.json" -> """{"name": "rule", "vars": {"pattern": "a(?=b)"}}""",
      "a.wv"       -> table
    ) { dir =>
      List(
        List("run", "-w", dir, "select regexp_like('ab', var.pattern)"),
        List("build", "-w", dir)
      ).foreach(args => shouldNameReason(args.mkString(" "), reason(args*), "regular expression"))
    }
    withProject("a.wv" -> table) { dir =>
      shouldNameReason(
        "--var",
        reason("build", "-w", dir, "--var", "pattern=a(?=b)"),
        "regular expression"
      )
      reason("build", "-w", dir, "--var", "pattern=ab") shouldBe None
    }
  }

  test("should size only the files that a pattern can match") {
    withProject("a.wv" -> table, "b.csv" -> "x\n1\n") { dir =>
      FileSystem.createDirectory(IOPath.parse(s"${dir}/other"))
      val big = IOPath.parse(s"${dir}/other/big.bin")
      FileSystem.writeString(big, "1" * ((1 << 20) + 1))
      reasonOverMegabyte("run", "-w", dir, "from '*.csv'") shouldBe None
      reasonOverMegabyte("run", "-w", dir, "from '**/*.csv'").getOrElse("") shouldContain
        "larger than 1 MB"
    }
  }

  test("should leave large files to the JVM, also behind a pattern") {
    withProject("a.wv" -> table) { dir =>
      val csv = IOPath.parse(s"${dir}/data/big.csv")
      FileSystem.writeString(csv, "x\n1\n")
      reasonOverMegabyte("run", "-w", dir, "from 'data/big.csv'") shouldBe None
      FileSystem.appendString(csv, s"${"1" * 1023}\n" * 1024)
      List("data/big.csv", "data/*.csv", s"${dir}/data/big.csv").foreach { path =>
        reasonOverMegabyte("run", "-w", dir, s"from '${path}'").getOrElse("") shouldContain
          "larger than 1 MB"
        reason("run", "-w", dir, s"from '${path}'") shouldBe None
      }
      reasonOverMegabyte("run", "-w", dir, "from a") shouldBe None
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
