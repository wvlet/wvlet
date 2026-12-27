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
package wvlet.lang.runner

import wvlet.lang.compiler.WorkEnv

import java.nio.file.Path

/** The [[FileFlowRunStore]] in a folder */
class FlowRunRegistry(registryDir: Path) extends FileFlowRunStore(registryDir.toString)

object FlowRunRegistry:
  /** The registry folder of the given work environment */
  def forWorkEnv(workEnv: WorkEnv): FlowRunRegistry = FlowRunRegistry(
    Path.of(FlowRunFiles.folderOf(workEnv))
  )
