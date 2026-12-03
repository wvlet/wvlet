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
package wvlet.lang.runner.compat

import wvlet.lang.engine.runtime.PlanAccelerator

/** No accelerator plugins: the GPU accelerator runs only in the JVM CLI */
trait AcceleratorsCompat:
  protected def gpuInstalled: Boolean = false

  protected def gpuDisabledByEnv: Boolean = false

  protected def loadGpu(): Either[String, PlanAccelerator] = Left(
    "the GPU accelerator needs the JVM wvlet CLI (Homebrew or a release package)"
  )
