package wvlet.lang.cli

import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.FlowExecutionResult
import wvlet.lang.runner.ModelBuildPlan
import wvlet.lang.runner.ModelBuilder
import wvlet.uni.test.UniTest

/**
  * Builds of a project of models with the sequential [[ModelBuilder]], and statements on its tables
  */
trait IncrementalBuildSupport:
  self: UniTest =>

  protected def project(models: String): String = CliRuns.newFolder("models.wv" -> models)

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
      try builder.build(ModelBuildPlan.planOn(p, dir, workEnv, select), fullRefresh, at)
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

  protected def runCli(args: String*): String = CliRuns.runCli(args*)

  // Runs statements on the build's L-Store database of `schema`, imported as d
  protected def runOn(dir: String, statements: String, schema: String = "main"): String = runCli(
    "run",
    s"import '${dir}/target/lstore/${schema}' as d\n${statements}"
  )

end IncrementalBuildSupport
