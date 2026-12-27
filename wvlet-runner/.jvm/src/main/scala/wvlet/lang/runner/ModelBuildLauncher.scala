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

import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.pipeline.BuildModel
import wvlet.lang.connector.Connector
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.control.Control
import wvlet.uni.log.LogSupport

/**
  * `wvlet build`: compiles the models of a work folder and builds the materialized ones in
  * dependency order on the flow executor
  */
object ModelBuildLauncher extends LogSupport:

  /** The models of a work folder, planned for a build */
  type BuildPlan = ModelBuildPlan

  /** Compile the work folder and plan a build of the selected models */
  def plan(
      workFolder: String,
      workEnv: WorkEnv,
      selectors: List[String],
      dbType: DBType
  ): BuildPlan = ModelBuildPlan.plan(workFolder, workEnv, selectors, dbType)

  /**
    * Fail when the selection reads a materialized model that is neither selected nor readable on
    * its engine (i.e., not built yet)
    */
  def checkUpstreamsBuilt(plan: BuildPlan, connectorFor: BuildModel => Connector): Unit = plan
    .checkUpstreamsBuilt(m => FederatedStageEngine.of(connectorFor(m)).tableExists(m.targetName))

  /**
    * Execute a build plan, after checking that unselected upstream models are built. The models
    * written to an L-Store database commit together at the end, so a failed build publishes none.
    * An `incremental` model is skipped when its sources are unchanged, unless `fullRefresh`. The
    * data tests of the plan run on the built rows: a failed one skips the models built on them, and
    * fails the build
    */
  def execute(
      plan: BuildPlan,
      profile: Profile,
      workEnv: WorkEnv,
      store: FlowRunStore,
      fullRefresh: Boolean = false
  ): FlowExecutionResult =
    val runnable =
      Control.withResource(ConnectorProvider(workEnv)) { provider =>
        // Probe each upstream on the engine it is built on
        def connectorFor(m: BuildModel): Connector = m
          .spec
          .engine
          .flatMap(e => profile.connectors.find(_.name == e))
          .map(provider.getConnector)
          .filter(FederatedStageEngine.canRunStages)
          .getOrElse(provider.getConnector(profile.defaultEngine))
        checkUpstreamsBuilt(plan, connectorFor)
        plan.withRunnableTests(workEnv)(m =>
          FederatedStageEngine.of(connectorFor(m)).tableExists(m.targetName)
        )
      }
    val tests             = ModelTestRun(runnable, workEnv)
    val (result, actions) = FlowRunLauncher.runFlowDef(
      runnable.flowWithTests,
      plan.unit,
      plan.compileResult,
      profile,
      workEnv,
      store,
      oneTransaction = true,
      incremental = plan.incrementalBuild(fullRefresh),
      typeStage = (_, model) => plan.withRemoteTypes(model).map(p => p.flow -> p.context),
      stageTests =
        runnable
          .tests
          .map(t => t.name -> ((query: ModelTestRun.TestQuery) => tests.run(t)(query)))
          .toMap
    )
    runnable.withTestResults(
      plan.withRefreshActions(result, actions, ModelBuildPlan.engineOf(profile, _)),
      tests
    )

  end execute

end ModelBuildLauncher
