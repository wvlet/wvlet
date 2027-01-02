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

import wvlet.lang.engine.runtime.PlanAccelerator
import wvlet.lang.runner.compat.AcceleratorsCompat

/**
  * The accelerators that engine sessions can use: the GPU plugin of the JVM CLI. `run` and `repl`
  * use an installed plugin by default; `wvlet server start` turns that default off
  * ([[setEnabledByDefault]]), so a server offloads only with a connector's `gpu: true`
  */
object Accelerators extends AcceleratorsCompat:
  @volatile
  private var byDefault: Boolean = true

  /** Whether sessions without a `gpu` connector property use an installed GPU plugin */
  def enabledByDefault: Boolean = byDefault

  def setEnabledByDefault(enabled: Boolean): Unit = byDefault = enabled

  /** Whether the GPU plugin is installed, without loading it */
  def isGpuInstalled: Boolean = gpuInstalled

  /** Whether `WVLET_GPU=off` keeps the plugin from loading in this process */
  def isGpuDisabled: Boolean = gpuDisabledByEnv

  /** The GPU accelerator, or why it can't run here. Loads cudf once per process */
  def gpu(): Either[String, PlanAccelerator] = loadGpu()

  @volatile
  private var warned = false

  /** Warn once per process that an installed GPU plugin can't run */
  def warnUnavailable(why: String, warn: String => Unit): Unit = synchronized {
    if !warned then
      warned = true
      warn(
        s"The GPU plugin is installed, but can't run (${why}). Queries run on the CPU; " +
          "set WVLET_GPU=off to skip the GPU"
      )
  }

end Accelerators
