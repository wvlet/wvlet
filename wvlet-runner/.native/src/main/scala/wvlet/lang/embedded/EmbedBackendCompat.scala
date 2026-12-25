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
package wvlet.lang.embedded

import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv

/** Profile connectors run on [[wvlet.lang.runner.PlanExecutor]]: connectors are JVM-only */
private[lang] object EmbedBackendCompat:
  def forProfile(baseDir: String, workEnv: WorkEnv, profile: Profile): EmbedBackend = EmbedBackend
    .planExecutor(baseDir, workEnv, profile)
