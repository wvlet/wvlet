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
package wvlet.lang.engine.generated

/**
  * Shapes the generator avoids, because the engine and DuckDB are known to differ there. Each has a
  * fixed query in [[KnownDifferences.all]], which must still differ the same way: when it doesn't,
  * the entry and its rule go. Entries are added only with the maintainer's approval
  */
object KnownDifferences:
  /**
    * One known difference: the results of `query` (on the engine, as `language`) and of `oracle`
    * (on DuckDB), as text, or `error`. `item` names the work item that fixes it
    */
  case class Entry(
      name: String,
      item: String,
      language: Language,
      query: String,
      duckdb: String,
      engine: String,
      oracle: Option[String] = None
  ):
    def oracleSql: String = oracle.getOrElse(query)

  enum Language:
    case Sql,
      Flow

  import Language.*

  // Not differences any more: the engine gives DuckDB's rows for these NaN shapes, and the seeds
  // of QueryGenerator.nanShaped test them. The other seeds keep avoiding them so that their queries,
  // and the feature floors over them, stay the same

  /** As [[inListAvoids]], for the values of a subquery */
  def inQueryAvoids(c: E.Col): Boolean = c.t == T.Float64 && c.name != "f"

  /** COUNT DISTINCT over a double column */
  def countDistinctAvoids(c: E.Col): Boolean = c.t == T.Float64 && c.name != "f"

  /** NaN in an IN list */
  def inListAvoids(l: Lit): Boolean = l.text.contains("NaN")

  /** MIN and MAX over a double column */
  def minMaxAvoids(c: E.Col): Boolean = c.t == T.Float64 && c.name != "f"

  val all: List[Entry] = List(
    Entry(
      "SUM of bigint past 64 bits",
      "2026-11-29-wvlet-correctness-sum-bigint-past-64-bits",
      Sql,
      """select sum(a) as x from (values (cast('9223372036854775807' as bigint)), (cast('1' as bigint))) as t(a)""",
      duckdb = "hugeint: (9223372036854775808)",
      engine = "error: A number is out of the range of its type"
    )
  )

end KnownDifferences
