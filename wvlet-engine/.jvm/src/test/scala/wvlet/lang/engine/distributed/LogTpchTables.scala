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
package wvlet.lang.engine.distributed

import wvlet.lang.engine.EngineConformance
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableAlteration
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.runtime.PlanAccelerator
import wvlet.lang.engine.vector.*

/**
  * The TPC-H tables of `spec/tpch` as L-Store tables of every shape a worker reads: several data
  * files each, `orders` with a delete file, and `nation` with a file older than a column's rename
  */
object LogTpchTables:
  private def newRoot(): String =
    s"target/cluster-lstore/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"

  private def table(name: String): (Schema, Batch) =
    val s = ParquetSource(name, s"spec/tpch/data/${name}.parquet")
    (s.schema, Batch.concat(s.schema, s.scan(ScanSpec()).toSeq))

  def create(): LogWarehouse =
    val root = newRoot()
    fill(new LogWarehouse(root, LogWarehouse.openOrCreate(root)))

  /** Write the tables into the new database `w` */
  def fill(w: LogWarehouse): LogWarehouse =
    EngineTPCHBench
      .tables
      .foreach { t =>
        val (schema, rows)      = table(t)
        val half                = rows.size / 2
        val (first, second)     = (rows.slice(0, half), rows.slice(half, rows.size))
        def renamed(to: String) = schema.mapFields(f =>
          if f.name == "n_name" then
            f.withName(to)
          else
            f
        )
        t match
          case "orders" =>
            // The first half twice: under wrong keys' rows, which the upsert replaces
            val wrong = Batch(first.columns.updated(1, second.column(1)).toArray, first.size)
            w.replace(t, schema, Seq(wrong))
            w.append(t, schema, Seq(second))
            val keys = Batch(Array(first.column(schema.names.indexOf("o_orderkey"))), first.size)
            w.upsertByKey(t, schema, Seq("o_orderkey"), Seq(keys), Seq(first))
          case "nation" =>
            w.replace(t, renamed("old_name"), Seq(first))
            w.alter(
              t,
              Seq(TableAlteration.RenameColumn("old_name", "n_name")),
              () => Nil,
              rewriteFiles = false
            )
            w.append(t, schema, Seq(second))
          case _ =>
            w.replace(t, schema, Seq(first))
            w.append(t, schema, Seq(second))
      }
    w.refresh()
    w

  end fill

  def register(e: WvletEngine, w: LogWarehouse): Unit = w.tables.foreach(e.catalog.register)

  /** TPC-H over the tables of `w`, compared with DuckDB over the Parquet files */
  def conformance(w: LogWarehouse, accelerator: PlanAccelerator): EngineConformance =
    EngineConformance(
      "spec/tpch",
      EngineTPCHBench
        .tables
        .map(t => s"create view ${t} as select * from 'spec/tpch/data/${t}.parquet'"),
      register(_, w),
      OptimizerOptions(),
      Some(accelerator)
    )

end LogTpchTables
