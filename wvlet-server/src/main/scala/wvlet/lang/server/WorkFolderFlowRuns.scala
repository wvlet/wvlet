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
package wvlet.lang.server

import wvlet.lang.access.Principal
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobSpec
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.FlowRunLauncher
import wvlet.lang.runner.FlowRunLauncher.LoadedFlows
import wvlet.lang.runner.FlowRunRecord
import wvlet.lang.runner.FlowRunStore
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.server.job.FlowJobs
import wvlet.uni.control.Control

/**
  * Runs the flows of the server's work folder as jobs. Flows compile when a run is submitted, so
  * unknown flows and compile errors fail the call instead of the run. Statements to external
  * engines are tagged with the caller's user and the run id
  */
class WorkFolderFlowRuns(workEnv: WorkEnv, profile: Profile, taskQueue: TaskQueue, jobs: FlowJobs):
  /** Start a run of a flow call such as `daily(segment = 'a')` */
  def startRun(flowCall: String, principal: Principal, queue: Option[String] = None): JobInfo =
    val (spec, loaded) = ProjectFlowRuns.invalidRequestOnError {
      val (flowName, args) = FlowRunLauncher.parseFlowCall(flowCall)
      val loaded           = load()
      val (_, flow)        = loaded.find(flowName)
      (FlowJobs.newRun(flow, args, principal), loaded)
    }
    submit(spec, loaded, principal, queue)

  /** Go on with a run that ended */
  def resumeRun(record: FlowRunRecord, principal: Principal): JobInfo =
    val (spec, loaded) = ProjectFlowRuns.invalidRequestOnError {
      val loaded    = load()
      val (_, flow) = loaded.find(record.flowName)
      (FlowJobs.resumedRun(flow, record, principal), loaded)
    }
    submit(spec, loaded, principal, None)

  /**
    * Stops the commands and stage tasks of a run that no process executes any more, such as one
    * that a stopped server left. The runs of projects have them in the same item store
    */
  def stopCommands(record: FlowRunRecord, principal: Principal): Unit =
    for
      runner <- jobs.commands(principal)
      stage  <- record.stages
      item   <- taskQueue.store.listItems(record.runId, stage.name)
      if !item.isTerminal
    do
      runner.cancel(item.attemptId)
    jobs.stopStages(record, principal)

  /** The body of a waiting run that a previous server process submitted */
  def bodyOf(spec: JobSpec): FlowJobs.Body = body(spec, CompiledOnce(() => load()))

  /** Compile the flows of the work folder as their runs do */
  def load(): LoadedFlows = FlowRunLauncher.loadFlows(
    workEnv.path,
    workEnv,
    Some(profile),
    sharedDatabases = jobs.sharedDatabases
  )

  private def submit(
      spec: JobSpec,
      loaded: LoadedFlows,
      principal: Principal,
      queue: Option[String]
  ): JobInfo =
    val compiled = CompiledOnce(() => load(), Some(loaded))
    val job      = jobs.submit(principal, spec, queue)(body(spec, compiled))
    compiled.dropIfWaiting(jobs, job)
    job

  private def body(spec: JobSpec, compiled: CompiledOnce[LoadedFlows]): FlowJobs.Body =
    (stages, options) =>
      // A store instance of its own: the run outlives the call that started it
      Control.withResource(FlowRunStore.forWorkEnv(workEnv)) { runStore =>
        FlowJobs.execute(
          spec,
          // Only server admins run these flows (see FlowApiImpl)
          () =>
            (
              compiled.get(),
              profile,
              Principal(spec.runAsUser, org = spec.runAsOrg, isAdmin = true)
            ),
          workEnv,
          runStore,
          taskQueue,
          options,
          jobs.commands,
          stages
        )
      }

end WorkFolderFlowRuns

/**
  * What a run compiled when it was submitted, or compiles when it starts. A waiting run compiles
  * again: it may wait for hours, and many runs may
  */
private[server] class CompiledOnce[A](compile: () => A, first: Option[A] = None):
  private val held = java.util.concurrent.atomic.AtomicReference(first)

  /** The compiled flows, for the one run that needs them */
  def get(): A = held.getAndSet(None).getOrElse(compile())

  /** Forgets what was compiled unless `job` has started */
  def dropIfWaiting(jobs: FlowJobs, job: JobInfo): Unit =
    if jobs.liveJob(FlowJobs.runIdOf(job.spec)).exists((_, started) => !started) then
      held.set(None)
