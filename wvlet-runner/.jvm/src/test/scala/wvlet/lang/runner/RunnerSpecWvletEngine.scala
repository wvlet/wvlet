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

import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile

/** Profiles running specs on the in-process wvlet engine (connector type `wvlet`) */
object WvletEngineProfiles:
  def of(properties: Map[String, Any] = Map.empty): Profile = Profile(
    name = "wvlet-engine",
    connectors = Seq(ConnectorConfig(name = "wvlet", `type` = "wvlet", properties = properties))
  )

/** spec/tpch on the wvlet engine, with the TPC-H tables registered from the data folder */
class RunnerSpecWvletEngineTPCH
    extends RunnerSpec(
      "spec/tpch",
      ignoredSpec = Map(
        "q1-test.wv" ->
          "avg(double) differs from DuckDB in the last digits (floating-point summation order)"
      ),
      engineProfile = Some(WvletEngineProfiles.of(Map("dataDir" -> "data")))
    )

/**
  * spec/tpch on the wvlet engine over TPC-H tables generated while they're scanned (`prepareTPCH`),
  * with no data files. Values differ from dbgen's, so only that queries run is checked
  */
class RunnerSpecWvletEngineTPCHGen
    extends RunnerSpec(
      "spec/tpch",
      ignoredSpec = Map("q1-test.wv" -> "Asserts dbgen's answer; generated values differ"),
      engineProfile = Some(WvletEngineProfiles.of(Map("prepareTPCH" -> true)))
    )

/**
  * spec/tpcds on the wvlet engine over TPC-DS tables generated while they're scanned
  * (`prepareTPCDS`), with no data files. Values differ from dsdgen's, so only that queries run is
  * checked; [[wvlet.lang.engine.TpcdsGenQueriesTest]] checks which return rows
  */
class RunnerSpecWvletEngineTPCDSGen
    extends RunnerSpec(
      "spec/tpcds",
      engineProfile = Some(WvletEngineProfiles.of(Map("prepareTPCDS" -> true))),
      tags = Seq(wvlet.uni.test.TestTag.Integration)
    )

/** spec/oltp on the wvlet engine, writing an in-memory `oltp` connector `app` */
class RunnerSpecOltp
    extends RunnerSpec(
      "spec/oltp",
      engineProfile = Some(
        WvletEngineProfiles
          .of()
          .copy(connectors =
            WvletEngineProfiles.of().connectors :+
              ConnectorConfig(
                name = "app",
                `type` = "oltp",
                properties = Map(
                  "ddl" ->
                    """create table accounts (id bigint primary key, name text, balance bigint);
                      |create index on accounts (name);
                      |create table stock (w_id int, item text, qty int, primary key (w_id, item));
                      |create table ledger (id bigint primary key, account bigint, amount bigint);
                      |""".stripMargin
                )
              )
          )
      )
    )

/** Queries of spec/wvlet-engine, which only the wvlet engine runs */
class RunnerSpecWvletEngineOnly
    extends RunnerSpec("spec/wvlet-engine", engineProfile = Some(WvletEngineProfiles.of()))

/** Queries of spec/engine-neg, which the wvlet engine must fail with the error they state */
class RunnerSpecWvletEngineNeg
    extends RunnerSpec("spec/engine-neg", engineProfile = Some(WvletEngineProfiles.of()))
    with NegativeSpec

/** spec/basic on the wvlet engine. The list of known gaps must only shrink */
class RunnerSpecWvletEngineBasic
    extends RunnerSpec(
      "spec/basic",
      knownGaps = Map(
        // Specs of DuckDB's own features
        "execute.wv" ->
          KnownGap(
            "DuckDB's extensions and inet type",
            "SQL statements are not supported by the wvlet engine"
          ),
        "from_table_function.wv" ->
          KnownGap(
            "DuckDB's list of its functions",
            "does not support the table function duckdb_functions"
          ),
        "save-with-options.wv" ->
          KnownGap(
            "DuckDB's parquet_metadata function, which checks the file that the engine wrote",
            "does not support the table function parquet_metadata"
          ),
        "use-connector.wv" ->
          KnownGap(
            "Switches to a connector that only the DuckDB profile has",
            "Connector 'duckdb' is not defined"
          )
      ),
      engineProfile = Some(WvletEngineProfiles.of())
    )

/**
  * The built-in `tpch` and `tpcds` catalogs (`from tpch.tiny.nation`) on the wvlet engine with no
  * benchmark properties in the profile
  */
class RunnerSpecWvletEngineBenchmarkCatalogs
    extends RunnerSpec("spec/benchmark-catalogs", engineProfile = Some(WvletEngineProfiles.of()))
