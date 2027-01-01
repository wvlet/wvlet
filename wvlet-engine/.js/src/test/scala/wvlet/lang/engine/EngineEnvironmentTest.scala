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
package wvlet.lang.engine

import wvlet.lang.engine.catalog.RemoteS3
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

import scala.scalajs.js

/** `sys.env` is empty on Node.js: the settings come from `process.env` */
class EngineEnvironmentTest extends UniTest:
  private val env = js.Dynamic.global.process.env.asInstanceOf[js.Dictionary[String]]

  private def withEnv[A](vars: (String, String)*)(body: => A): A =
    val before = vars.map((k, _) => k -> env.get(k))
    vars.foreach((k, v) => env(k) = v)
    try body
    finally before.foreach {
        case (k, Some(v)) =>
          env(k) = v
        case (k, None) =>
          env.remove(k)
      }

  test("should read the S3 endpoint of the environment") {
    withEnv("AWS_ENDPOINT_URL" -> "http://all", "AWS_ENDPOINT_URL_S3" -> "http://s3") {
      RemoteS3.environmentEndpoint shouldBe Some("http://s3")
    }
    withEnv("AWS_ENDPOINT_URL" -> "http://all", "AWS_ENDPOINT_URL_S3" -> "") {
      RemoteS3.environmentEndpoint shouldBe Some("http://all")
    }
  }

  test("should turn off the optimizations that the environment names") {
    val o = Optimization.ImpliedJoinEqualities
    OptimizerOptions.fromSystem().isEnabled(o) shouldBe true
    withEnv(OptimizerOptions.EnvName -> o.name) {
      OptimizerOptions.fromSystem().isEnabled(o) shouldBe false
    }
  }

  test("should read the parallelism of the environment") {
    withEnv("WVLET_ENGINE_PARALLELISM" -> "3") {
      TaskRunner.configuredParallelism(8) shouldBe 3
    }
  }

end EngineEnvironmentTest
