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
import wvlet.lang.model.DataType.SchemaType

/** What is known about a model's definition since the build of its table */
enum BuiltModelState:
  /** No build has written the model's table yet */
  case NotBuilt

  /** The table was built from the current definition */
  case Unchanged

  /** The definition changed since the table was built */
  case DefinitionChanged

  /** The definition returns other columns than the table has */
  case ColumnsChanged

  /** Nothing tells whether the definition changed */
  case Unknown

  /** Whether the table differs from what a build of the current definition would write */
  def isChanged: Boolean = this == DefinitionChanged || this == ColumnsChanged

object BuiltModelState:

  /**
    * The state of `model`, whose table is `table`
    *
    * @param definedAtMillis
    *   When the files that define the model were last saved
    * @param fingerprint
    *   The fingerprint of the current definition, which tells more than the time does: a checkout
    *   saves files without changing them
    */
  def of(
      model: BuildModel,
      table: Option[BuiltTable],
      definedAtMillis: Long,
      fingerprint: => Option[String]
  ): BuiltModelState =
    table match
      case None =>
        NotBuilt
      case Some(t) if hasOtherColumns(model, t) =>
        ColumnsChanged
      // A history has rows that no definition can give again
      case Some(_) if model.spec.isSnapshot =>
        Unchanged
      case Some(t) if t.fingerprint.exists(f => fingerprint.contains(f)) =>
        Unchanged
      case Some(t) =>
        t.builtAtMillis.orElse(t.builtBeforeMillis) match
          case Some(at) if definedAtMillis > at =>
            DefinitionChanged
          case _ if t.builtAtMillis.isDefined =>
            Unchanged
          case _ =>
            Unknown

  // An untyped model, over tables that were unknown when it was compiled, has no columns to compare
  private def hasOtherColumns(model: BuildModel, table: BuiltTable): Boolean =
    val tpe                             = model.model.relationType
    def names(ns: Seq[String])          = ns.map(_.toLowerCase)
    val defined                         = tpe.fields.map(_.name.name)
    tpe.isResolved && defined.nonEmpty && !defined.contains("*") &&
    names(defined) != names(table.schema.fields.map(_.name.name))

end BuiltModelState

/**
  * The stored table of a model
  *
  * @param builtAtMillis
  *   When a build wrote it, where its storage tells
  * @param fingerprint
  *   The fingerprint of the definition it was built from, which `incremental` models record
  * @param builtBeforeMillis
  *   A time that no build is later than, for a storage that doesn't tell `builtAtMillis`
  */
case class BuiltTable(
    schema: SchemaType,
    builtAtMillis: Option[Long] = None,
    fingerprint: Option[String] = None,
    builtBeforeMillis: Option[Long] = None
)
