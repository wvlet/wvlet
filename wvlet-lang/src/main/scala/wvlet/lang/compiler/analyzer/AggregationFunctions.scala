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

import wvlet.lang.model.DataType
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
    "first",
    "last",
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

  /** Whether the array type has an aggregation of this name */
  def isMember(name: String): Boolean = aggregates.contains(name) || statistics.contains(name)

  /**
    * Aggregations declared to return A whose value is fractional even when the input is an integer
    */
  private val fractional = Set(
    "avg",
    "median",
    "variance",
    "stddev",
    "stddev_pop",
    "stddev_samp",
    "var_pop",
    "var_samp",
    "approx_quantile"
  )

  /** The type that A stands for in a method of `array[A]` for elements of type `elem` */
  def elementTypeFor(method: String, elem: DataType): DataType =
    elem match
      case DataType.ByteType | DataType.ShortType | DataType.IntType | DataType.LongType
          if fractional.contains(method) =>
        DataType.DoubleType
      case _ =>
        elem

  /**
    * SQL aggregates of DuckDB, Trino, and the engine that are not members of the array type, called
    * as `f(expr)`. `AggregateNamesTest` checks the list against DuckDB and the engine
    */
  private val sqlAggregates: Set[String] = Set(
    // DuckDB
    "any_value",
    "approx_count_distinct",
    "approx_top_k",
    "arg_max",
    "arg_max_null",
    "arg_max_nulls_last",
    "arg_min",
    "arg_min_null",
    "arg_min_nulls_last",
    "argmax",
    "argmin",
    "array_agg",
    "bitstring_agg",
    "combine_aggr",
    "count_star",
    "countif",
    "decimal_average",
    "entropy",
    "favg",
    "fsum",
    "group_concat",
    "histogram",
    "histogram_exact",
    "kahan_sum",
    "kurtosis_pop",
    "list",
    "listagg",
    "lttb",
    "mad",
    "mean",
    "mode",
    "product",
    "quantile",
    "quantile_cont",
    "quantile_disc",
    "regr_avgx",
    "regr_avgy",
    "regr_sxx",
    "regr_sxy",
    "regr_syy",
    "reservoir_quantile",
    "sem",
    "sum_no_overflow",
    "sumkahan",
    "variant_group_object",
    // Trino
    "approx_distinct",
    "approx_most_frequent",
    "approx_percentile",
    "approx_set",
    "bitwise_and_agg",
    "bitwise_or_agg",
    "bitwise_xor_agg",
    "checksum",
    "every",
    "geometric_mean",
    "map_union",
    "multimap_agg",
    "numeric_histogram",
    "qdigest_agg",
    "reduce_agg",
    "set_agg",
    "set_union",
    "tdigest_agg",
    // The engine
    "sum_if"
  )

  /** The names of the calls `f(expr)` that aggregate rows, lowercase */
  val callNames: Set[String] = aggregates ++ statistics ++ sqlAggregates

  /** Whether a call `f(expr)` of this name aggregates rows */
  def isAggregateCall(name: String): Boolean = callNames(name.toLowerCase)

  /** The aggregates whose value depends on the order of the rows, lowercase */
  private val orderedAggregates: Set[String] = Set(
    "array_agg",
    "collect_list",
    "first",
    "group_concat",
    "last",
    "list",
    "listagg",
    "string_agg"
  )

  /** Whether the value of the aggregate `name` depends on the order of the rows */
  def followsOrder(name: String): Boolean = orderedAggregates(name.toLowerCase)

  private def isMember(d: DotRef): Boolean = isMember(d.name.leafName)

  private def isCall(i: Identifier): Boolean = isAggregateCall(i.leafName)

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
