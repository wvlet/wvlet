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
package wvlet.lang.runner.engine

import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.engine.exec.Operator
import wvlet.lang.engine.runtime.PlanAccelerator
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.test.UniTest

/** The engine sessions of the clients of one [[ConnectorProvider]] */
class ClientSessionTest extends UniTest:
  private val config = ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true)

  private object FakeGpu extends PlanAccelerator:
    override def name: String                                                               = "gpu"
    override def accelerate(p: RuntimePlan, cpu: RuntimePlan => Operator): Option[Operator] = None

  private def withProvider[A](body: ConnectorProvider => A): A =
    val p = ConnectorProvider(WorkEnv(path = "."))
    try body(p)
    finally p.close()

  private def sessionOf(p: ConnectorProvider): WvletEngineSession =
    p.getConnector(config) match
      case w: WvletEngineConnector =>
        w.session
      case other =>
        fail(s"Unexpected connector ${other}")

  test("should keep the choice of the GPU to the client that made it") {
    withProvider { p =>
      val shared = sessionOf(p)
      val a      = sessionOf(p.forClient())
      val b      = sessionOf(p.forClient())
      a.useGpu(FakeGpu)
      Seq(a, b, shared).map(_.usesGpu) shouldBe Seq(true, false, false)
      b.useGpu(FakeGpu)
      b.useDevice(WvletEngineSession.CpuDevice)
      Seq(a, b, shared).map(_.usesGpu) shouldBe Seq(true, false, false)
    }
  }

  test("should keep the choice of a transaction block after it, for its client alone") {
    withProvider { p =>
      val a = sessionOf(p.forClient())
      val b = sessionOf(p.forClient())
      a.useGpu(FakeGpu)
      b.useGpu(FakeGpu)
      a.transaction(rollback = false) { block =>
        block.usesGpu shouldBe true
        block.useDevice(WvletEngineSession.CpuDevice)
        true
      }
      Seq(a, b).map(_.usesGpu) shouldBe Seq(false, true)
    }
  }

  test("should return one session per client and connector") {
    withProvider { p =>
      val client = p.forClient()
      sessionOf(client) shouldBeTheSameInstanceAs sessionOf(client)
      (sessionOf(client) eq sessionOf(p.forClient())) shouldBe false
      sessionOf(client).lock shouldBeTheSameInstanceAs sessionOf(p).lock
    }
  }

end ClientSessionTest
