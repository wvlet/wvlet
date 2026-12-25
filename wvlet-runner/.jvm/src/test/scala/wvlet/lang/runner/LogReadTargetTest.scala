/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.runner

import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.vector.*
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.nio.file.Files

/** Statements that write an L-Store table which they read, while another process changes it */
class LogReadTargetTest extends UniTest:
  private given QueryProgressMonitor = QueryProgressMonitor.noOp

  private val schema = Schema(IndexedSeq(Field("k", PType.Int64), Field("v", PType.Int64)))

  private def rows(xs: (Long, Long)*): Seq[Batch] = Seq(
    Batch(
      Array(Vec.fromValues(PType.Int64, xs.map(_._1)), Vec.fromValues(PType.Int64, xs.map(_._2))),
      xs.size
    )
  )

  private def withRunner[A](f: (PlanScriptRunner, LogWarehouse) => A): A =
    val dir     = Files.createTempDirectory("wvlet-read-target").toRealPath()
    val profile = Profile(
      "test",
      List(
        ConnectorConfig(
          name = "wvlet",
          `type` = "wvlet",
          default = true,
          properties = Map("lstore" -> "db")
        )
      )
    )
    val runner = PlanScriptRunner(
      WorkEnv(dir.toString, logLevel = LogLevel.WARN),
      profile,
      interactive = false
    )
    try
      run(runner, "from [[1::long, 10::long]] as t(k, v)\nsave to t")
      run(runner, "from [[2::long, 20::long]] as t(k, v)\nappend to t")
      val root = dir.resolve("db").toString
      f(runner, new LogWarehouse(root, LogWarehouse.openOrCreate(root)))
    finally
      runner.close()

  private def run(runner: PlanScriptRunner, q: String): Unit = runner
    .runStatement(QueryRequest(q))
    .getAllErrors
    .headOption
    .foreach(e => throw e)

  private def keys(w: LogWarehouse): Seq[Any] =
    w.refresh()
    w.table("t")
      .scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(b.column(0).get(_)))
      .toSeq
      .sortBy(_.toString)

  for cond <- Seq(
      "v in (from t group by k % 2 as g agg v.max as m select m)",
      "v = (from t select v.max as m)",
      "exists { from t as u where u.k = t.k and u.v = 20 }"
    )
  do
    test(s"should evaluate a delete's subquery over the whole table: ${cond}") {
      withRunner { (runner, w) =>
        run(runner, "from [[1::long, 5::long]] as t(k, v)\nappend to t")
        run(runner, s"from t\nwhere ${cond}\ndelete")
        w.refresh()
        val values =
          w.table("t")
            .scan(ScanSpec())
            .flatMap(b => (0 until b.size).map(b.column(1).get(_)))
            .toSeq
            .toSet
        values shouldBe (
          if cond.contains("group by") then
            Set(5L)
          else
            Set(5L, 10L)
        )
      }
    }

  test("should delete and merge in the current database of use") {
    withRunner { (runner, _) =>
      val other = Files.createTempDirectory("wvlet-read-target-db").toRealPath()
      run(runner, s"create database '${other}/dev' as dev")
      run(runner, "use dev")
      run(runner, "from [[1::long, 10::long]] as t(k, v)\nsave to t")
      run(runner, "from [[2::long, 20::long]] as t(k, v)\nappend to t")
      run(runner, "from t\nwhere v = (from t select v.max as m)\ndelete")
      run(
        runner,
        "from [[1::long, 11::long]] as s(k, v)\nappend to t on k\n  when matched then update v = new.v"
      )
      run(runner, "from t select k, v\ntest _.rows should be [[1, 11]]")
    }
  }

  test("should save a table to itself, also in a block") {
    withRunner { (runner, w) =>
      run(runner, "from t where k > 1\nsave to t")
      keys(w) shouldBe Seq(2L)
      run(
        runner,
        """transaction {
          |  from [[3::long, 30::long]] as t(k, v) append to t
          |  from t where k > 2 save to t
          |}""".stripMargin
      )
      keys(w) shouldBe Seq(3L)
    }
  }

end LogReadTargetTest
