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

import wvlet.lang.access.*
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.FlowRunLauncher
import wvlet.lang.runner.FlowRunOptions
import wvlet.lang.runner.FlowRunStore
import wvlet.uni.control.Control

import java.nio.file.Files

/** Flows that read the databases of the server by name, as the user they run as */
class SharedDatabasesFlowTest extends SharedDatabasesFixture:
  private val text =
    """flow copy = {
      |  stage raw = from sales.t
      |  stage named = from sales.main.t
      |  stage saved = from raw save to copied
      |}
      |""".stripMargin

  test("should run a flow with the grants of its user, also when compiled before the database") {
    withServer(
      // What a wrong reading of `sales.t` as a schema of the flow's own catalog would need
      grant(Privilege.ownership, SecurableObject.catalog("memory"), gus),
      grant(Privilege.ownership, SecurableObject.catalog("memory"), eva)
    ) { s =>
      val work = Files.createTempDirectory(folder, "flow")
      Files.writeString(work.resolve("copy.wv"), text)
      val workEnv            = WorkEnv(work.toString)
      val profile            = Profile(name = "server", connectors = Seq(engine))
      def load(p: Principal) = FlowRunLauncher.loadFlows(
        work.toString,
        workEnv,
        principal = p,
        accessControl = s.access,
        connectors = Some(profile),
        sharedDatabases = s.databases
      )
      def succeeds(flows: FlowRunLauncher.LoadedFlows): Boolean =
        Control.withResource(FlowRunStore.inFolder(Files.createTempDirectory(folder, "runs"))) {
          store =>
            !FlowRunLauncher
              .execute(
                flows,
                "copy",
                profile,
                workEnv,
                store,
                run = FlowRunOptions(sharedDatabases = s.databases)
              )
              .hasError
        }
      val early = Seq(eva, gus).map(u => u -> load(u)).toMap
      s.run(root, "create database 's3://lake/ops/sales' as sales")
      s.run(root, "from [['sales row']] as r(v) save to sales.main.t")
      for u <- Seq(eva, gus) do
        succeeds(early(u)) shouldBe false
        succeeds(load(u)) shouldBe false
      s.access.grant(grant(Privilege.read, SecurableObject.catalog("sales"), eva))
      succeeds(early(eva)) shouldBe true
      succeeds(load(eva)) shouldBe true
      succeeds(load(gus)) shouldBe false
    }
  }

end SharedDatabasesFlowTest
