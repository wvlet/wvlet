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

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.CompilationUnit

/** The language of a query text given to [[WvletEmbed.query]] */
enum QueryLanguage extends Enum[QueryLanguage]:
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

  /** The language a request names (`QueryRequest.language`): Wvlet when unset */
  def ofRequest(language: Option[String]): QueryLanguage = language
    .filter(_.nonEmpty)
    .map(l =>
      of(l).getOrElse(
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Unknown query language: ${l}. Use auto, sql, or wvlet")
      )
    )
    .getOrElse(Wvlet)

  /**
    * A new compilation unit of `text` in `language`. For [[Auto]] the text is parsed to pick the
    * language, and a parse failure of both languages is thrown
    */
  def unitOf(text: String, language: QueryLanguage): CompilationUnit =
    language match
      case Wvlet =>
        CompilationUnit.fromWvletString(text)
      case Sql =>
        CompilationUnit.fromSqlString(text)
      case Auto =>
        if WvletEmbed.parse(text, Auto)._1.sourceFile.isSQL then
          CompilationUnit.fromSqlString(text)
        else
          CompilationUnit.fromWvletString(text)

end QueryLanguage
