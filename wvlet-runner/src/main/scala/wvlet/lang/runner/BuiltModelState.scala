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

import wvlet.lang.compiler.pipeline.BuildModel
import wvlet.lang.compiler.pipeline.IncrementalModel
import wvlet.lang.compiler.pipeline.IncrementalState
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.model.RelationType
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

  /** Whether the definition is known to differ from the one that the table was built from */
  def isChanged: Boolean = this == DefinitionChanged || this == ColumnsChanged

object BuiltModelState:
  /**
    * The state of an incremental model from what the build that last wrote its table recorded, or
    * None without that record ([[WvletEngineSession.recordedState]])
    */
  def ofRecorded(
      model: IncrementalModel,
      recorded: Option[IncrementalState]
  ): Option[BuiltModelState] = ofRecorded(model.fingerprint, recorded)

  private def ofRecorded(
      fingerprint: => String,
      recorded: Option[IncrementalState]
  ): Option[BuiltModelState] = recorded
    .filter(_.rules == IncrementalState.RulesVersion)
    .map(r =>
      if r.fingerprint == fingerprint then
        Unchanged
      else
        DefinitionChanged
    )

  /**
    * The state of `model`, whose table is `table`. What the table recorded decides. Without a
    * record, its columns and the time of the model's files do
    *
    * @param definedAtMillis
    *   When the files that define the model were last saved
    * @param fingerprint
    *   The fingerprint of the current definition
    */
  def of(
      model: BuildModel,
      table: Option[BuiltTable],
      definedAtMillis: => Long,
      fingerprint: => String
  ): BuiltModelState =
    table match
      case None =>
        NotBuilt
      case Some(_) if model.spec.isSnapshot =>
        // A history has rows that no definition can give again
        Unchanged
      case Some(t) =>
        ofRecorded(fingerprint, t.recorded).getOrElse {
          if hasOtherColumns(model, t) then
            ColumnsChanged
          else if t.builtAtMillis.orElse(t.builtBeforeMillis).exists(definedAtMillis > _) then
            DefinitionChanged
          else if t.builtAtMillis.isDefined then
            Unchanged
          else
            Unknown
        }

  // The engine lists new columns last, so the order tells nothing. A model over tables that were
  // unknown when it was compiled has no columns to compare
  private def hasOtherColumns(model: BuildModel, table: BuiltTable): Boolean =
    val tpe                                   = model.model.relationType
    def namesOf(t: RelationType): Set[String] = t.fields.map(_.name.name.toLowerCase).toSet
    val defined                               = namesOf(tpe)
    tpe.isResolved && defined.nonEmpty && !defined.contains("*") && defined != namesOf(table.schema)

end BuiltModelState

/**
  * The stored table of a model
  *
  * @param builtAtMillis
  *   When a build wrote it, where its storage tells
  * @param recorded
  *   What the build of an `incremental` model recorded
  * @param builtBeforeMillis
  *   A time that no build is later than, for a storage that doesn't tell `builtAtMillis`
  */
case class BuiltTable(
    schema: SchemaType,
    builtAtMillis: Option[Long] = None,
    recorded: Option[IncrementalState] = None,
    builtBeforeMillis: Option[Long] = None
)
