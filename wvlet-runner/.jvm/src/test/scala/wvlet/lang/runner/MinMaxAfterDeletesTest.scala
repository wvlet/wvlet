package wvlet.lang.runner

import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.nio.file.Files

/** `footer_min_max` over warehouse tables: the footers of their files hold deleted rows too */
class MinMaxAfterDeletesTest extends UniTest:
  private given QueryProgressMonitor = QueryProgressMonitor.noOp

  for storage <- Seq("lstore", "warehouse") do
    test(s"should not count deleted rows in the min and max of a table in ${storage}") {
      val dir     = Files.createTempDirectory("wvlet-min-max").toRealPath()
      val profile = Profile(
        "test",
        Seq(
          ConnectorConfig(
            name = "wvlet",
            `type` = "wvlet",
            default = true,
            properties = Map(storage -> dir.resolve("tables").toString)
          )
        )
      )
      val runner = PlanScriptRunner(
        WorkEnv(dir.toString, logLevel = LogLevel.WARN),
        profile,
        interactive = false
      )
      def run(q: String): Unit = runner
        .runStatement(QueryRequest(q))
        .getAllErrors
        .headOption
        .foreach(e => throw e)
      def check(min: Any, max: Any): Unit = run(
        s"from t\nagg id.min as a, id.max as b\ntest _.rows should be [[${min}, ${max}]]"
      )
      try
        run("from [[1], [2], [3], [4], [5]] as t(id)\nsave to t")
        check(1, 5)
        run("from t\nwhere id = 5\ndelete")
        check(1, 4)
        run("from [[9], [10]] as t(id)\nappend to t")
        run("from t\nwhere id = 1 or id = 10\ndelete")
        check(2, 9)
        run("from t\ndelete")
        check(null, null)
      finally
        runner.close()
    }

  end for

end MinMaxAfterDeletesTest
