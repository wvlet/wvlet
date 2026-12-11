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

/** The language of a query text given to [[WvletEmbed.query]] */
enum QueryLanguage:
  /** Wvlet statements */
  case Wvlet

  /** SQL statements, which keep no definitions for later queries */
  case Sql

  /**
    * The language whose parser accepts the text. When both do, Wvlet, unless the Wvlet parser
    * splits the text into more statements than SQL (lowercase `select a from t where …`)
    */
  case Auto

object QueryLanguage:
  /** The language named `name` (`wvlet`, `sql`, or `auto`, in any case) */
  def of(name: String): Option[QueryLanguage] = values.find(_.toString.equalsIgnoreCase(name))
