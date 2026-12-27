package wvlet.lang.runner

import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.model.expr.FunctionArg
import wvlet.lang.runner.connector.ConnectorProvider

/**
  * The JVM's executor, whose runs are the expected ones: WVLET_UPDATE_FLOW_DOC_RUNS=1 writes them
  */
class FlowExecutorDocRunsTest extends FlowDocRuns:
  override protected def isUpdating: Boolean = sys.env.contains("WVLET_UPDATE_FLOW_DOC_RUNS")

  override protected def run(
      loaded: FlowLoader.LoadedFlows,
      name: String,
      args: List[FunctionArg],
      profile: Profile,
      workEnv: WorkEnv
  ): FlowExecutionResult =
    val (unit, flow) = loaded.find(name)
    given Context    = loaded
      .compileResult
      .context
      .withCompilationUnit(unit)
      .newContext(Symbol.NoSymbol)
    val provider = ConnectorProvider(workEnv)
    try FlowExecutor(
        provider.getConnector(profile.defaultEngine),
        workEnv,
        registry = Some(FlowRunStore.ofType(FlowRunStore.STORE_TYPE_FILE, workEnv)),
        defaultEngineName = profile.defaultEngine.name,
        activationSinks = FlowDocCases.sinks ++ FlowExecutor.defaultActivationSinks,
        typeStage = loaded.typeStage
      ).execute(flow, args = args)
    finally provider.close()
