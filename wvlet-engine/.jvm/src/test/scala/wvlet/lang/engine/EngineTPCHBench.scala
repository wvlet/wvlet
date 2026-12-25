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
package wvlet.lang.engine

import java.sql.Connection

/**
  * Helpers the engine tests share for the TPC-H and TPC-DS queries ([[BenchmarkQueries]]). The
  * benchmark itself is the `engine-bench` command of wvlet-bench.
  */
object EngineTPCHBench:
  export BenchmarkQueries.{benchUnit, queryNumber, queryOf, sfLabel}

  /** The TPC-H tables */
  val tables: Seq[String] = BenchmarkQueries.tpchTables

  def execute(conn: Connection, sql: String): Unit =
    val st = conn.createStatement()
    try st.execute(sql)
    finally st.close()

end EngineTPCHBench
