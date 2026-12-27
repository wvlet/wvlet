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
package wvlet.lang.runner.federation

import wvlet.lang.api.StatusCode

/**
  * A pushdown into, or estimate of, the remote parts of a federated statement that can be turned
  * off
  */
enum FederationOption(val name: String):
  /**
    * Move filter conjuncts over joins to the input whose columns they read, and run portable
    * filters inside remote parts
    */
  case FilterPushdown extends FederationOption("federation_filter_pushdown")

  /** Select only the columns the rest of the statement reads from each remote part */
  case ColumnPruning extends FederationOption("federation_column_pruning")

  /** Run a `limit` inside the remote part below it; an `order by` stays on the engine */
  case LimitPushdown extends FederationOption("federation_limit_pushdown")

  /**
    * Ask each part's connector for an estimate of its rows (and distinct values) at plan time, for
    * the engine's join order and the remote-row guard
    */
  case RemoteStats extends FederationOption("federation_remote_stats")

  /**
    * Inline a small join input from another site into the remote part of the other input as typed
    * `VALUES`, so that the join and the operators above it run remotely
    */
  case ShipSmallSide extends FederationOption("federation_ship_small_side")

  /**
    * Run a partial aggregation of one input of a cross-connector inner join inside its remote part,
    * when every aggregate reads only that input
    */
  case PartialAgg extends FederationOption("federation_partial_agg")

  /**
    * Read the rows of a DuckDB part through a temporary Parquet file that DuckDB writes (`COPY ...
    * TO '<tmp>.parquet'`), instead of as text rows parsed into the declared types
    */
  case ParquetTransport extends FederationOption("federation_parquet_transport")

end FederationOption

object FederationOption:
  def fromName(name: String): Option[FederationOption] = values.find(_.name == name)

/** Which pushdowns into remote parts run; every one runs by default */
case class FederationOptions(disabled: Set[FederationOption] = Set.empty):
  def isEnabled(o: FederationOption): Boolean = !disabled.contains(o)

  def withDisabled(o: FederationOption*): FederationOptions = copy(disabled = disabled ++ o)
  def withEnabled(o: FederationOption*): FederationOptions  = copy(disabled = disabled -- o)
  def noDisabled(): FederationOptions                       = copy(disabled = Set.empty)

object FederationOptions:
  val PropertyName: String = "wvlet.federation.disabled"
  val EnvName: String      = "WVLET_FEDERATION_DISABLED"

  /** Parse comma-separated option names to disable. Unknown names are an error */
  def parse(names: String): FederationOptions =
    val disabled = names
      .split(",")
      .map(_.trim)
      .filter(_.nonEmpty)
      .map { n =>
        FederationOption
          .fromName(n)
          .getOrElse {
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"Unknown federation option in ${PropertyName}: ${n} (available: ${FederationOption
                    .values
                    .map(_.name)
                    .mkString(", ")})"
              )
          }
      }
    FederationOptions(disabled.toSet)

  /**
    * The options set by the wvlet.federation.disabled system property or the
    * WVLET_FEDERATION_DISABLED environment variable (every pushdown runs when neither is set)
    */
  def fromSystem(): FederationOptions = sys
    .props
    .get(PropertyName)
    .orElse(sys.env.get(EnvName))
    .map(parse)
    .getOrElse(FederationOptions())

end FederationOptions
