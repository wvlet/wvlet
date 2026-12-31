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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.frontend.FrontendRPC
import wvlet.lang.api.v1.job.*
import wvlet.lang.runner.connector.WvletServerClient
import wvlet.lang.test.WvletDITest
import wvlet.uni.http.HttpServer
import wvlet.uni.test.UniTest

/** Tasks over RPC: who may submit, see, cancel, and retry them, and what a runner does */
class WvletServerMachineTest extends WvletDITest:
  import WvletServerIdentityTest.*

  initDesign:
    _.add(
      WvletServer.testDesign(
        WvletServerConfig(
          apiKeys = Some(apiKeyFile),
          accessPolicy = Some(
            write(
              "machine-access.json",
              """{"orgAdmins": {"acme": ["carol@example.com"]}, "grants": [
                {"privilege": "run_job", "on": "org acme", "to": "org acme"},
                {"privilege": "run_task", "on": "machine box", "to": "user alice@example.com"},
                {"privilege": "serve", "on": "machine box", "to": "user dave@example.com"}
              ]}"""
            )
          ),
          machines = Some(
            write("machines.jsonc", """{"machines": {"box": {"cpus": 4, "memory": "8GB"}}}""")
          )
        )
      )
    )

  private def withRpc[U](key: String)(body: FrontendRPC.RPCSyncClient => U): U =
    val rpc = WvletServerClient.newRPCClient(
      s"http://localhost:${dep[HttpServer].localPort}",
      Some(key)
    )
    try body(rpc)
    finally rpc.close()

  private def submit(key: String, command: String = "make"): String =
    withRpc(key)(_.JobApi.submitTask(TaskSubmitRequest(TaskSpec(command))).jobId)

  test("run, cancel, and retry a task with a runner of its own identity") {
    val id = submit(aliceKey)
    withRpc(aliceKey) { rpc =>
      val j = rpc.JobApi.getJob(JobRequest(id))
      (j.kind, j.state, j.waitingReason) shouldBe
        (JobKind.TASK, JobState.QUEUED, Some("no runner is connected on box"))
      rpc.MachineApi.listMachines().machines.map(m => (m.name, m.cpus, m.isConnected)) shouldBe
        Seq(("box", 4, false))
    }
    val attempt =
      withRpc(daveKey) { runner =>
        val a = runner.MachineApi.leaseTask(TaskLeaseRequest("box", "r1", 5000)).task.get.attempt
        runner.MachineApi.startTask(TaskStartRequest("box", a)).accepted shouldBe true
        a
      }
    withRpc(aliceKey)(_.JobApi.cancelJob(JobRequest(id))).state shouldBe JobState.RUNNING
    withRpc(daveKey) { runner =>
      runner.MachineApi.heartbeat(TaskHeartbeatRequest("box", Seq(attempt))).cancel shouldBe
        Seq(attempt)
      runner
        .MachineApi
        .finishTask(TaskFinishRequest("box", attempt, TaskOutcome.CANCELED))
        .accepted shouldBe true
    }
    withRpc(aliceKey) { rpc =>
      rpc.JobApi.getJob(JobRequest(id)).state shouldBe JobState.CANCELED
      val again = rpc.JobApi.retryJob(JobRetryRequest(id))
      (again.jobId == id, again.state) shouldBe (false, JobState.QUEUED)
      rpc.JobApi.cancelJob(JobRequest(again.jobId)).state shouldBe JobState.CANCELED
    }
  }

  test("keep tasks from callers without run_task, org admins included") {
    val id = submit(aliceKey)
    for key <- Seq(bobKey, carolKey, daveKey) do
      intercept[Exception](submit(key)).getMessage shouldContain "run_task"
    // Sees the job as an org admin, and still can't touch what runs on the machine
    withRpc(carolKey) { rpc =>
      rpc.JobApi.getJob(JobRequest(id)).jobId shouldBe id
      intercept[Exception](rpc.JobApi.cancelJob(JobRequest(id))).getMessage shouldContain "run_task"
    }
    withRpc(bobKey) { rpc =>
      intercept[Exception](rpc.JobApi.getJob(JobRequest(id))).getMessage.toLowerCase shouldContain
        "not found"
      intercept[Exception](rpc.JobApi.getTaskLog(TaskLogRequest(id)))
        .getMessage
        .toLowerCase shouldContain "not found"
      rpc.MachineApi.listMachines().machines shouldBe Nil
    }
    withRpc(aliceKey) { rpc =>
      intercept[Exception](rpc.MachineApi.leaseTask(TaskLeaseRequest("box", "r1")))
        .getMessage shouldContain "serve"
      rpc.JobApi.cancelJob(JobRequest(id)).state shouldBe JobState.CANCELED
      rpc.JobApi.getTaskLog(TaskLogRequest(id)).text shouldBe ""
    }
    withRpc(carolKey) { rpc =>
      intercept[Exception](rpc.JobApi.getTaskLog(TaskLogRequest(id))).getMessage shouldContain
        "run_task"
      intercept[Exception](rpc.JobApi.retryJob(JobRetryRequest(id))).getMessage shouldContain
        "run_task"
    }
  }

end WvletServerMachineTest

class WvletServerMachineConfigTest extends UniTest:
  import WvletServerIdentityTest.*

  test("refuse a local pool whose processes couldn't reach the server") {
    def load(host: String, pool: String = "") = WvletServerConfig(
      host = host,
      machines = Some(
        write(
          "machines.jsonc",
          s"""{"pools": {"small": {"launcher": "local", "cpus": 1, "memory": "1GB", "maxRunning": 1,
             |  "command": ["python3", "/opt/runner.py"], "account": "wvlet-task"${pool}}}}"""
            .stripMargin
        )
      )
    ).loadMachineConfig()
    val e = intercept[WvletLangException](load("192.0.2.5"))
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "pool 'small'"
    load("192.0.2.5", """, "server": "https://wvlet.example.com"""").isPool("small") shouldBe true
    Seq("localhost", "127.0.0.1", "0.0.0.0", "::").foreach { host =>
      load(host).isPool("small") shouldBe true
    }
  }

  test("refuse a port that can't exist") {
    val e = intercept[WvletLangException](WvletServer.unusedPortFrom(70000))
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "from 0 to 65535"
    WvletServer.unusedPortFrom(0) shouldBe 0
  }

  test("run commands on machines only with authentication, on loopback too") {
    val machines = Some(
      write("machines.jsonc", """{"machines": {"box": {"cpus": 4, "memory": "8GB"}}}""")
    )
    def check(c: WvletServerConfig): Unit = c.checkAuthentication(
      c.loadAuthenticators(),
      c.loadAccessControl()
    )
    val e = intercept[WvletLangException](check(WvletServerConfig(machines = machines)))
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "machines.jsonc needs"
    check(WvletServerConfig(machines = machines, authToken = Some("t")))

    // Everyone who has the one token is the same admin
    intercept[WvletLangException](
      check(WvletServerConfig(unrecordedUsers = Seq("collector"), authToken = Some("t")))
    ).getMessage shouldContain "unrecordedUsers"
  }

end WvletServerMachineConfigTest
