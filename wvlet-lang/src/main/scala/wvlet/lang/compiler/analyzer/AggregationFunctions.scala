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
package wvlet.lang.compiler.analyzer

import wvlet.lang.model.expr.*

/**
  * The functions that turn the rows of a group into one value. The array type of the standard
  * library holds these next to the functions of array values, so the names tell them apart
  */
object AggregationFunctions:

  /** Members of the array type that aggregate a column */
  val aggregates: Set[String] = Set(
    "count",
    "count_distinct",
    "count_if",
    "count_approx_distinct",
    "arbitrary",
    "any",
    "min",
    "max",
    "min_by",
    "max_by",
    "map_agg",
    "to_array",
    "bool_and",
    "bool_or",
    "string_agg",
    "sum",
    "avg",
    "median",
    "approx_quantile",
    "bit_and",
    "bit_or",
    "bit_xor"
  )

  /** Members of the array type that compute statistics of a column */
  val statistics: Set[String] = Set(
    "variance",
    "stddev",
    "stddev_pop",
    "stddev_samp",
    "var_pop",
    "var_samp",
    "corr",
    "covar_pop",
    "covar_samp",
    "regr_slope",
    "regr_intercept",
    "regr_r2",
    "regr_count",
    "kurtosis",
    "skewness"
  )

  /** Common SQL aggregates that are not members of the array type, called as `f(expr)` */
  private val sqlAggregates: Set[String] = Set(
    "any_value",
    "approx_count_distinct",
    "approx_distinct",
    "approx_percentile",
    "array_agg",
    "bitwise_and_agg",
    "bitwise_or_agg",
    "bitwise_xor_agg",
    "every",
    "group_concat",
    "list",
    "listagg",
    "mode",
    "quantile_cont",
    "quantile_disc"
  )

  private def isMember(d: DotRef): Boolean =
    val n = d.name.leafName
    aggregates(n) || statistics(n)

  private def isCall(i: Identifier): Boolean =
    val n = i.leafName.toLowerCase
    aggregates(n) || statistics(n) || sqlAggregates(n)

  /**
    * The operands of an aggregation, i.e. the expressions evaluated for each row of a group: the
    * receiver of a member (`expr.sum`), the arguments, and the filter. None if the expression is
    * not an aggregation, or is a window call, which reads the rows after the aggregation
    */
  def operandsOf(e: Expression): Option[List[Expression]] =
    e match
      case f: FunctionApply if f.window.isEmpty =>
        f.base match
          case d: DotRef if isMember(d) =>
            Some(d.qualifier :: f.args ++ f.filter)
          case i: Identifier if isCall(i) =>
            Some(f.args ++ f.filter)
          case _ =>
            None
      case d: DotRef if isMember(d) =>
        Some(List(d.qualifier))
      case _ =>
        None

end AggregationFunctions
