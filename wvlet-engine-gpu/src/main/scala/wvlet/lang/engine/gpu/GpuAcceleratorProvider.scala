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

import wvlet.lang.engine.runtime.PlanAccelerator
import wvlet.lang.engine.runtime.PlanAcceleratorProvider

/**
  * Registers [[GpuAccelerator]] for the CLI's plugin loader (`wvlet install gpu`). It creates one
  * only when cudf's native libraries load and a CUDA device is usable; the settings come from the
  * `WVLET_GPU_*` environment variables ([[GpuConfig.fromEnv]]).
  */
class GpuAcceleratorProvider extends PlanAcceleratorProvider:
  override def name: String = "gpu"

  override def create(): Either[String, PlanAccelerator] =
    GpuRuntime.unavailableReason match
      case Some(why) =>
        Left(why)
      case None =>
        Right(GpuAccelerator())

  override def create(disabledFeatures: Set[String]): Either[String, PlanAccelerator] =
    GpuRuntime.unavailableReason match
      case Some(why) =>
        Left(why)
      case None =>
        val config = GpuConfig.fromEnv()
        Right(
          GpuAccelerator(
            config.withDisabled(config.disabled ++ GpuFeature.parse(disabledFeatures.mkString(",")))
          )
        )
