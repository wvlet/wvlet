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
package wvlet.lang.jdbc

import wvlet.lang.api.WvletLangException
import wvlet.lang.embedded.BoundQuery
import wvlet.lang.embedded.QueryLanguage
import wvlet.lang.embedded.QueryParameters

import java.sql.SQLException

/**
  * `?` parameters of a prepared statement, replaced by literals before the text compiles
  * ([[QueryParameters]])
  */
private[jdbc] object SqlParameters:

  /** The number of `?` parameters in `text` */
  def count(text: String, language: QueryLanguage): Int = mappingErrors(
    QueryParameters.count(text, language)
  )

  /**
    * `text` with its `?` parameters replaced by the literals of `values` (1-based), and the
    * language to run it in, where the parameters were found
    */
  def bind(text: String, values: Map[Int, Any], language: QueryLanguage): BoundQuery =
    val params = (1 to count(text, language)).map(i =>
      values.getOrElse(i, throw SQLException(s"No value is set for parameter ${i}", "07001"))
    )
    if params.isEmpty then
      BoundQuery.of(text, Nil, Nil, language)
    else
      mappingErrors(QueryParameters.bind(text, params, language))

  private def mappingErrors[A](body: => A): A =
    try
      body
    catch
      case e: WvletLangException =>
        throw SQLException(e.getMessage, "22023", e)

end SqlParameters
