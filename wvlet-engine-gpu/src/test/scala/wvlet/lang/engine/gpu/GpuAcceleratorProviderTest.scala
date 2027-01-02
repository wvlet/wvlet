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
package wvlet.lang.engine.gpu

import wvlet.lang.engine.runtime.PlanAcceleratorProvider
import wvlet.uni.test.UniTest

import java.util.ServiceLoader
import scala.jdk.CollectionConverters.*

/** The CLI finds the GPU accelerator through ServiceLoader (`wvlet plugin install gpu`) */
class GpuAcceleratorProviderTest extends UniTest:
  test("should register the gpu provider for ServiceLoader") {
    val providers = ServiceLoader.load(classOf[PlanAcceleratorProvider]).iterator().asScala.toList
    val gpu       = providers.find(_.name == "gpu")
    gpu.map(_.getClass) shouldBe Some(classOf[GpuAcceleratorProvider])
    // Without a device (CI's cudf jar has no native libraries), it says why instead of failing
    gpu.get.create() match
      case Left(why) =>
        GpuRuntime.isAvailable shouldBe false
        why.nonEmpty shouldBe true
      case Right(a) =>
        a.name shouldBe "gpu"
  }
