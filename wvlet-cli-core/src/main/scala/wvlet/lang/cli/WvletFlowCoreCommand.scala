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

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.FileFlowRunStore
import wvlet.lang.runner.FlowLoader
import wvlet.lang.runner.FlowRunStore
import wvlet.lang.runner.SequentialFlowRunner
import wvlet.lang.skill.SkillEnv
import wvlet.uni.cli.launcher.argument
import wvlet.uni.cli.launcher.command
import wvlet.uni.io.FileSystem
import wvlet.uni.log.LogLevel

/**
  * The `wvlet flow` group of the npm and Native CLIs. Flows run one stage at a time with
  * [[SequentialFlowRunner]]
  */
class WvletFlowCoreCommand(opts: WvletCliGlobalOption) extends WvletFlowCommands:

  // On Node.js, logs print to the console instead of a log file
  override protected def flowLogLevel: LogLevel =
    if opts.debugMode || opts.logLevelName.isDefined || !FileSystem.isNode then
      opts.logLevel
    else
      LogLevel.WARN

  @command(description = "Show the usage of flow commands", isDefault = true)
  def help: Unit = println(
    "Usage: wvlet flow (run <flow>|list|show <flow>|session [list|show <run_id>]) (flow scheduler, backfill, and session cancel, resume, and clean are in the JVM CLI)"
  )

  @command(description = "Run a flow defined in the working folder, one stage at a time")
  def run(
      flowOption: WvletFlowOption,
      @argument(description = "Flow to run: a name or a flow call like \"F(segment = 'a')\"")
      name: String
  ): Unit =
    checkRunStore(flowOption)
    val (flowName, args)  = FlowLoader.parseFlowCall(name)
    val profile           = flowOption.resolveProfile
    val (loaded, workEnv) = loadFlows(flowOption, toRun = true)
    val runner            = SequentialFlowRunner(loaded, profile, workEnv)
    val result            =
      try runner.run(flowName, args)
      finally runner.close()
    println(result.toPrettyBox())
    if result.hasError then
      throw WvletCliCommands.ReportedFailure(s"Flow ${flowName} failed")

  @command(description = "List flow run sessions, or show one: session list | show <run_id>")
  def session(
      flowOption: WvletFlowOption,
      @argument(description = "Sub command: list | show")
      sub: String = "list",
      @argument(description = "Run id (required for show)")
      runId: Option[String] = None
  ): Unit =
    checkRunStore(flowOption)
    val store = FileFlowRunStore.forWorkEnv(WorkEnv(flowOption.root, flowLogLevel))
    sub match
      case "list" =>
        print(FlowRunReport.list(store.list(), System.currentTimeMillis()))
      case "show" =>
        val id = runId.getOrElse(
          throw StatusCode.INVALID_ARGUMENT.newException("Usage: wvlet flow session show <run_id>")
        )
        val run = store
          .get(id)
          .getOrElse(
            throw StatusCode.INVALID_ARGUMENT.newException(s"Flow run '${id}' is not found")
          )
        print(FlowRunReport.show(run, System.currentTimeMillis()))
      case "cancel" | "resume" | "clean" =>
        throw WvletCli.jvmOnly(s"wvlet flow session ${sub}")
      case other =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Unknown session sub command: ${other}. Use list or show")

  // A run recorded elsewhere than the user asked for would be missed by `session` and `depends on`
  private def checkRunStore(flowOption: WvletFlowOption): Unit = flowOption
    .runStore
    .orElse(SkillEnv.get(FlowRunStore.STORE_TYPE_ENV))
    .filter(_ != FlowRunStore.STORE_TYPE_FILE)
    .foreach(t => throw WvletCli.jvmOnly(s"The flow run store ${t}"))

end WvletFlowCoreCommand
