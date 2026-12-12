package wvlet.lang.cli

import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.FlowExecutionResult
import wvlet.lang.runner.ModelBuildPlan
import wvlet.lang.runner.ModelBuilder
import wvlet.uni.io.IO
import wvlet.uni.test.UniTest

/**
  * Builds of a project of models with the sequential [[ModelBuilder]], and statements on its tables
  */
trait IncrementalBuildSupport:
  self: UniTest =>

  protected def project(models: String): String =
    val dir = IO.createTempDirectory(prefix = "incremental-build-test")
    IO.writeString(dir.resolve("models.wv"), models)
    dir.path

  protected def build(
      dir: String,
      select: List[String] = Nil,
      fullRefresh: Boolean = false,
      profile: Option[Profile] = None,
      at: Option[Long] = None
  ): FlowExecutionResult =
    val workEnv = WorkEnv(dir)
    val p       = profile.getOrElse(WvletBuildOption(workFolder = dir).resolveProfile)
    val builder = ModelBuilder(p, workEnv)
    val result  =
      try builder.build(ModelBuildPlan.plan(dir, workEnv, select, DBType.Wvlet), fullRefresh, at)
      finally builder.close()
    if result.hasError then
      fail(
        result
          .stageResults
          .flatMap(_.error)
          .map(e => e.toString + e.getStackTrace.take(25).mkString("\n  ", "\n  ", ""))
          .mkString("\n")
      )
    result

  protected def runCli(args: String*): String =
    val out = java.io.ByteArrayOutputStream()
    Console.withOut(out)(WvletCli.launcher.execute(args.toArray))
    out.toString

  // Runs statements on the build's L-Store database of `schema`, imported as d
  protected def runOn(dir: String, statements: String, schema: String = "main"): String = runCli(
    "run",
    s"import '${dir}/target/lstore/${schema}' as d\n${statements}"
  )

end IncrementalBuildSupport
