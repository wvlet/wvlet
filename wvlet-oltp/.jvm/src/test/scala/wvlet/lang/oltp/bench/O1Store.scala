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
package wvlet.lang.oltp.bench

import wvlet.lang.oltp.Isolation
import wvlet.lang.oltp.OltpConfig
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.table.TableDdl
import wvlet.uni.io.IOPath

/** Store folders filled with the initial rows of an [[O1Workload]] */
object O1Store:
  /**
    * Writes the initial rows into a new store at `dir`, for an `oltp` connector to open with the
    * same `ddl`, and waits until the merges of its runs are done
    */
  def load(dir: IOPath, ddl: String, workload: O1Workload, threads: Int = 16): Unit =
    val tables = TableDdl.parse(ddl).map(t => t.name -> t).toMap
    val target = OltpTarget.onDisk(dir, OltpConfig().withIsolation(Isolation.SI))
    try
      O1Workload.loadInParallel(workload.initialRows(), threads) { (table, rows) =>
        val t  = tables(table)
        val tx = target.store.begin()
        try
          rows.foreach(r => t.table.upsert(tx, t.keyOfRow(r), t.encodeRow(r)))
          tx.commit()
        finally
          tx.rollback()
      }
      target.finishLoad()
    finally
      target.close()

end O1Store
