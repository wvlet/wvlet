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
package wvlet.lang.compiler.pipeline

/**
  * The definition of a model that a build wrote, stored as table properties of its L-Store table in
  * the build's transaction. An incremental model records it in its [[IncrementalState]] instead
  *
  * @param fingerprint
  *   The fingerprint of the model's build statements ([[IncrementalState.fingerprintOf]])
  * @param builtAtMillis
  *   When the build started, in epoch milliseconds
  */
case class BuiltDefinition(fingerprint: String, builtAtMillis: Long):
  def properties: Map[String, String] = Map(
    BuiltDefinition.DefinitionKey -> s"${BuiltDefinition.Version}:${fingerprint}",
    BuiltDefinition.BuiltAtKey    -> builtAtMillis.toString
  )

object BuiltDefinition:
  /** The version of the fingerprint. A definition of another version is read as not recorded */
  val Version: Int = 1

  val DefinitionKey: String = "wvlet.build.definition"
  val BuiltAtKey: String    = "wvlet.build.built_at"

  /** The definition recorded in table properties, or None without one of this version */
  def fromProperties(properties: Map[String, String]): Option[BuiltDefinition] =
    for
      definition <- properties.get(DefinitionKey)
      if definition.startsWith(s"${Version}:")
      builtAt <- properties.get(BuiltAtKey).flatMap(_.toLongOption)
    yield BuiltDefinition(definition.stripPrefix(s"${Version}:"), builtAt)

end BuiltDefinition
