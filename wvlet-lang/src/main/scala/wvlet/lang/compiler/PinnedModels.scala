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
package wvlet.lang.compiler

/**
  * What expanding a query does with the models pinned by `model <name> in <connector>`. Their
  * bodies name tables of that connector, and carry nothing that tells so once inlined
  */
enum PinnedModels:
  /** Inlined as other models, for a query that is only looked at */
  case Inlined

  /** Left as scans, other than those pinned to `inlined`, so that each is run on its connector */
  case Kept(inlined: Option[String] = None)

  /** Inlined in a query that runs on `connector`, and an error for a model of another one */
  case OnlyOf(connector: () => String)

  /** The connector that the inlined bodies run on, when known */
  def target: Option[String] =
    this match
      case Inlined =>
        None
      case Kept(inlined) =>
        inlined
      case OnlyOf(connector) =>
        Some(connector())

end PinnedModels
