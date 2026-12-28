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
package wvlet.lang.connector.hive

import wvlet.lang.compiler.connector.QueryState
import wvlet.lang.compiler.connector.QueryStats

/**
  * Reads the tasks and input of a statement from the log that HiveServer2 keeps of it. The log has
  * Tez's counters when `hive.tez.exec.print.summary` is on, and nothing of them for a statement
  * that ran no job
  */
object HiveQueryLog:
  private val counter = """.*\s([A-Z_]+): (\d+)\s*""".r

  /**
    * @param elapsedMillis
    *   the time that the client measured, with the compilation of the query
    */
  def statsOf(log: Seq[String], elapsedMillis: Long): QueryStats =
    // A statement of several jobs has the counters of each
    val counters =
      log
        .collect { case counter(name, value) =>
          name -> BigInt(value)
        }
        .groupMapReduce(_._1)(_._2)(_ + _)
    def long(name: String): Option[Long] = counters.get(name).filter(_.isValidLong).map(_.toLong)
    def int(name: String): Option[Int]   = counters.get(name).filter(_.isValidInt).map(_.toInt)
    QueryStats(
      QueryState.Finished,
      rowsProcessed = long("INPUT_RECORDS_PROCESSED"),
      bytesProcessed = long("INPUT_SPLIT_LENGTH_BYTES"),
      elapsedMs = Some(elapsedMillis),
      splitsCompleted = int("NUM_SUCCEEDED_TASKS"),
      splitsTotal = int("TOTAL_LAUNCHED_TASKS")
    )

end HiveQueryLog
