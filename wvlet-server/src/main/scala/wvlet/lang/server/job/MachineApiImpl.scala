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
package wvlet.lang.server.job

import wvlet.lang.access.Principal
import wvlet.lang.api.v1.job.*
import wvlet.lang.server.auth.Authenticator.principalOf
import wvlet.uni.http.RequestAttribute
import wvlet.uni.http.RequestAttributes
import wvlet.uni.http.ServiceStatus

/** Answers the runners of machines, and lists the machines for the caller */
class MachineApiImpl(tasks: MachineTasks) extends MachineApi:
  import MachineApiImpl.*

  override def listMachines(attributes: RequestAttributes): MachineList = MachineList(
    tasks.machines(principalOf(attributes))
  )

  override def leaseTask(
      request: TaskLeaseRequest,
      attributes: RequestAttributes
  ): TaskLeaseResponse = tasks.lease(principalOf(attributes), request)

  override def claimLaunch(
      request: LaunchClaimRequest,
      attributes: RequestAttributes
  ): LaunchClaimResponse =
    val code = attributes
      .get(launchCode)
      .getOrElse(
        throw ServiceStatus
          .PERMISSION_DENIED_U14
          .newException("Only the code of a launch can claim it")
      )
    tasks.claim(code, request)

  override def fetchTask(
      request: TaskFetchRequest,
      attributes: RequestAttributes
  ): TaskLeaseResponse = tasks.fetch(callerOf(attributes), request)

  override def startTask(
      request: TaskStartRequest,
      attributes: RequestAttributes
  ): TaskStartResponse = TaskStartResponse(
    tasks.started(callerOf(attributes), request.machine, request.attempt, request.runnerId)
  )

  override def heartbeat(
      request: TaskHeartbeatRequest,
      attributes: RequestAttributes
  ): TaskHeartbeatResponse = tasks.heartbeat(callerOf(attributes), request)

  override def appendLog(request: TaskLogAppend, attributes: RequestAttributes): TaskLogAppended =
    tasks.appendLog(callerOf(attributes), request)

  override def appendOutput(
      request: TaskLogAppend,
      attributes: RequestAttributes
  ): TaskLogAppended = tasks.appendOutput(callerOf(attributes), request)

  override def finishTask(
      request: TaskFinishRequest,
      attributes: RequestAttributes
  ): TaskFinishResponse = TaskFinishResponse(tasks.finished(callerOf(attributes), request))

end MachineApiImpl

object MachineApiImpl:
  /** The querier that the token of a request was made for. Such a request has no principal */
  val querier: RequestAttribute[LaunchedQuerier] = RequestAttribute("wvlet.querier")

  /** The launch whose code a request shows. It may only call `claimLaunch` */
  val launchCode: RequestAttribute[LaunchCode] = RequestAttribute("wvlet.launchCode")

  val claimPath: String = s"/${classOf[MachineApi].getName}/claimLaunch"

  /** All that a querier may call. Everything else needs a user */
  val querierPaths: Set[String] = Set(
    "fetchTask",
    "startTask",
    "heartbeat",
    "appendLog",
    "appendOutput",
    "finishTask"
  ).map(m => s"/${classOf[MachineApi].getName}/${m}")

  private def callerOf(attributes: RequestAttributes): Principal | LaunchedQuerier = attributes
    .get(querier)
    .getOrElse(principalOf(attributes))

end MachineApiImpl
