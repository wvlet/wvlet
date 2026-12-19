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
package bench

import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths

class EngineBenchMainTest extends UniTest:
  import BenchJvms.*

  test("reject a misspelled option instead of running the defaults") {
    val e = intercept[IllegalArgumentException](
      EngineBenchMain.validate(Seq("tpch", "--pases", "10"))
    )
    e.getMessage shouldContain "--pases"
  }

  test("reject an unknown command and an extra argument") {
    intercept[IllegalArgumentException](EngineBenchMain.validate(Seq("tpc-h")))
    intercept[IllegalArgumentException](EngineBenchMain.validate(Seq("tpch", "q1")))
    intercept[IllegalArgumentException](EngineBenchMain.validate(Seq("tpch", "--sf")))
  }

  test("accept every form of known options") {
    EngineBenchMain.validate(
      Seq(
        "tpch",
        "--sf",
        "10",
        "--queries=q1,q6",
        "--contents",
        "--time-compile=false",
        "--jvm-opt=-XX:+UseZGC",
        "--jvm-opt",
        "-Xss4m",
        "--help"
      )
    )
    EngineBenchMain.validate(Seq("mixed", "--toggles", "fair_coordinators"))
    EngineBenchMain.validate(
      Seq("dist", "--data", "d", "--workers=local@a,ssh:h@b", "--slots", "4", "--skip-local")
    )
    EngineBenchMain.validate(Seq("--help"))
  }

  test("require dist's data folder and check its optimizations before starting a JVM") {
    intercept[WvletLangException](DistBenchOption().validate()).getMessage shouldContain "--data"
    intercept[WvletLangException](DistBenchOption(data = "no-such-dir").validate())
    intercept[WvletLangException](
      DistBenchOption(data = "spec/tpch", disable = "no_such_toggle").validate()
    )
    DistBenchOption(data = "spec/tpch", disable = "distributed_mode_selection").validate()
    intercept[WvletLangException](
      DistBenchOption(data = "spec/tpch", workers = "sh:h@a").validate()
    )
    DistBenchOption(data = "spec/tpch", workers = "local@a,ssh:h@b,ssh:h2").validate()
  }

  test("expand the fair preset, keeping options given on the command line") {
    val expanded = EngineBenchMain.expandPreset(Seq("tpch", "--preset", "fair", "--passes", "3"))
    expanded shouldBe
      Seq(
        "tpch",
        "--preset",
        "fair",
        "--passes",
        "3",
        "--keys=none",
        "--stats=footer_only",
        "--time-compile=true",
        "--contents=true",
        "--duckdb-defaults=false"
      )
    EngineBenchMain.expandPreset(Seq("tpch", "--preset=fair", "--contents=false")) shouldContain
      "--passes=10"
    EngineBenchMain
      .expandPreset(Seq("tpch", "--preset=fair", "--contents=false"))
      .contains("--contents=true") shouldBe false
    intercept[IllegalArgumentException](EngineBenchMain.expandPreset(Seq("tpch", "--preset", "x")))
  }

  test("merge JVMs' reports by median, recomputing the ratio and requiring equal row counts") {
    val header = Seq(
      "query",
      "duckdb_median_ms",
      "engine_median_ms",
      "ratio",
      "engine_rows",
      "contents"
    )
    def t(rows: Seq[String]*): Table = Table(header, rows)
    val merged                       = mergeTables(
      Seq(
        t(Seq("q1", "10.0", "30.0", "3.00", "4", "match")),
        t(Seq("q1", "20.0", "20.0", "1.00", "4", "match")),
        t(Seq("q1", "30.0", "50.0", "1.67", "4", "match"))
      )
    )
    merged.rows shouldBe Seq(Seq("q1", "20.0", "30.0", "1.50", "4", "match"))
    merged.mismatches shouldBe Nil

    val differ = mergeTables(
      Seq(
        t(Seq("q1", "1.0", "1.0", "1.00", "4", "match")),
        t(Seq("q1", "1.0", "1.0", "1.00", "5", "match"))
      )
    )
    differ.mismatches.size shouldBe 1
    differ.mismatches.head shouldContain "engine_rows"

    val gap = mergeTables(
      Seq(
        t(
          Seq("q1", "1.0", "1.0", "1.00", "4", "match"),
          Seq("q2", "2.0", "2.0", "1.00", "1", "match")
        ),
        t(Seq("q2", "4.0", "4.0", "1.00", "1", "match"))
      )
    )
    gap.rows shouldBe Seq(Seq("q2", "3.0", "3.0", "1.00", "1", "match"))
    gap.mismatches shouldBe Seq("not in every JVM's report: q1")
  }

  test("report the spread across JVMs per query and for the total") {
    val header = Seq("query", "engine_median_ms", "error")
    val tables = Seq(1.0, 2.0, 3.0, 4.0, 5.0).map(x =>
      Table(header, Seq(Seq("q1", s"${x}", ""), Seq("q2", s"${x * 10}", "")))
    )
    val spread = spreadOf(tables, Seq("engine_median_ms"))
    spread.map(_.take(2)) shouldBe
      Seq(
        Seq("q1", "engine_median_ms"),
        Seq("q2", "engine_median_ms"),
        Seq("total", "engine_median_ms")
      )
    spread.head.drop(2) shouldBe Seq("5", "1.0", "2.0", "3.0", "4.0", "5.0")
    spread.last.drop(2) shouldBe Seq("5", "11.0", "22.0", "33.0", "44.0", "55.0")
    quantile(Seq(1.0, 2.0), 0.25) shouldBe 1.25
  }

  test("run the fair preset in this JVM and record the command line in the env file") {
    val out = Files.createTempDirectory(Paths.get("target"), "engine-bench-test")
    EngineBenchMain.run(
      Seq(
        "tpch",
        "--sf",
        "0.01",
        "--data-dir",
        "spec/tpch/data",
        "--queries",
        "q1,q6",
        "--runs",
        "1",
        "--preset",
        "fair",
        "--passes",
        "1",
        "--in-process",
        "--out-dir",
        out.toString
      )
    )
    val tsv = Files.readAllLines(out.resolve("tpch-sf0.01.tsv"))
    tsv.size shouldBe 3
    tsv.get(1) shouldContain "match"
    Files.exists(out.resolve("tpch-sf0.01.runs.tsv")) shouldBe true
    Files.exists(out.resolve("tpch-sf0.01.passes.tsv")) shouldBe true
    val env = Files.readString(out.resolve("tpch-sf0.01.env.txt"))
    env shouldContain "command: engine-bench tpch --sf 0.01"
    env shouldContain "--keys=none --stats=footer_only"
    env shouldContain "keys NoKeys"
  }

end EngineBenchMainTest
