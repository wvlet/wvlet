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

import wvlet.lang.compiler.pipeline.IncrementalModel
import wvlet.lang.compiler.pipeline.IncrementalState
import wvlet.lang.runner.engine.WvletEngineSession

/** What is known of a model's definition compared with the one that its last build used */
enum BuiltModelState:
  /** The model has no table or view */
  case NotBuilt

  /** The table records the same definition */
  case Unchanged

  /**
    * The table records another definition. The record includes the line of the model in its file
    * and the wvlet version, so a model that only moved, or an upgrade, gives this too
    */
  case DefinitionChanged

  /** The definition isn't recorded, but its columns aren't those of the table */
  case ColumnsChanged

  /** The definition isn't recorded, and nothing shows a change */
  case Unknown

object BuiltModelState:
  /**
    * The state of an incremental model from what the build that last wrote its table recorded, or
    * None without that record ([[WvletEngineSession.recordedState]])
    */
  def ofRecorded(
      model: IncrementalModel,
      recorded: Option[IncrementalState]
  ): Option[BuiltModelState] = recorded
    .filter(_.rules == IncrementalState.RulesVersion)
    .map(r =>
      if r.fingerprint == model.fingerprint then
        Unchanged
      else
        DefinitionChanged
    )

end BuiltModelState
