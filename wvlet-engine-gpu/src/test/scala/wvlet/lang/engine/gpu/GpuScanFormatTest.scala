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
package wvlet.lang.engine.gpu

import ai.rapids.cudf.ColumnVector
import wvlet.lang.engine.gpu.GpuPlans.using
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.test.UniTest

/**
  * Loads every TPC-H column into the device cache with both scan formats and checks they hold the
  * same column, timing each load. Skipped without a CUDA device. `WVLET_GPU_TEST_DATA` names
  * another folder of TPC-H Parquet files (e.g. SF10).
  */
class GpuScanFormatTest extends UniTest:
  private val dataDir = sys.env.getOrElse("WVLET_GPU_TEST_DATA", "spec/tpch/data")
  private val tables  = Seq(
    "lineitem",
    "orders",
    "partsupp",
    "part",
    "customer",
    "supplier",
    "nation",
    "region"
  )

  /** The column read by a fresh cache, so that the load decodes it; the caller closes it */
  private def load(f: GpuScanFormat, path: String, name: String): ColumnVector =
    val c = GpuColumnCache(Long.MaxValue, scanFormat = f)
    try c.column(path, name)
    finally c.clear()

  private def timed[A](f: => A): (A, Double) =
    val t0 = System.nanoTime()
    val a  = f
    (a, (System.nanoTime() - t0) / 1e6)

  test("should cache the same columns from Parquet and Arrow streams") {
    if !GpuRuntime.isAvailable then
      ignore("No CUDA device")
    GpuRuntime.init(GpuConfig())
    var parquetMs = 0.0
    var arrowMs   = 0.0
    tables.foreach { t =>
      val path  = s"${dataDir}/${t}.parquet"
      val names =
        val pf = Parquet.open(path)
        try pf.schema.fields.map(_.name)
        finally pf.close()
      var tp = 0.0
      var ta = 0.0
      var th = 0.0
      names.foreach { name =>
        // Read the file once first, so neither format pays for cold file reads
        drain(path, name)
        val (p, msP) = timed(load(GpuScanFormat.Parquet, path, name))
        val (a, msA) = timed(load(GpuScanFormat.Arrow, path, name))
        val (_, msH) = timed(drain(path, name))
        try
          (t, name, a.getType) shouldBe (t, name, p.getType)
          a.getRowCount shouldBe p.getRowCount
          a.getNullCount shouldBe p.getNullCount
          using(a.equalToNullAware(p)) { eq =>
            using(eq.all()) { s =>
              (t, name, s.getBoolean) shouldBe (t, name, true)
            }
          }
        finally
          a.close()
          p.close()
        info(
          f"${t}.${name}: parquet ${msP}%.1f ms, arrow ${msA}%.1f ms (host decode and encode ${msH}%.1f ms)"
        )
        tp += msP
        ta += msA
        th += msH
      }
      info(
        f"${t}: parquet ${tp}%.0f ms, arrow ${ta}%.0f ms (host ${th}%.0f ms, ${names.size} columns)"
      )
      parquetMs += tp
      arrowMs += ta
    }
    info(f"All columns: parquet ${parquetMs}%.0f ms, arrow ${arrowMs}%.0f ms")
  }

  /** The Arrow stream of a column, read on the host only */
  private def drain(path: String, name: String): Long =
    val pf = Parquet.open(path)
    try
      val in  = GpuArrow.stream(pf, name, pf.rowGroups.indices)
      val buf = new Array[Byte](1 << 20)
      var n   = 0L
      var k   = in.read(buf)
      while k >= 0 do
        n += k
        k = in.read(buf)
      in.close()
      n
    finally
      pf.close()

end GpuScanFormatTest
