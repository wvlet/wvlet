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

import wvlet.uni.cloud.iceberg.Iceberg
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetDatasetWriteOptions
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.cloud.parquet.ParquetTableFormat
import wvlet.uni.cloud.parquet.ParquetWriteMode

import java.time.LocalDate

case class MadeUpRepair(
    repair_id: Long,
    repaired_on: LocalDate,
    bike_type: String,
    part: String,
    cost: Double
) derives wvlet.uni.weaver.Weaver

/**
  * Generates the made-up Iceberg table that the "Files from URLs" page of the playground reads: two
  * commits of one file per bike type, then one that deletes rows with delete files. An engine's
  * `delete` would rewrite the data files instead.
  *
  * {{{
  * rm -rf /tmp/wvlet-playground wvlet-ui-playground/public/data/repairs
  * ./sbt "engineJVM/Test/runMain wvlet.lang.engine.generatePlaygroundTable"
  * cp -R /tmp/wvlet-playground/repairs wvlet-ui-playground/public/data/
  * }}}
  *
  * The metadata records the folder it is written to, so write to one that names nobody.
  */
@main
def generatePlaygroundTable(): Unit =
  val root    = "/tmp/wvlet-playground/repairs"
  val bikes   = Seq("classic", "electric", "cargo")
  val parts   = Seq("brake", "tire", "chain", "light", "test")
  val options = ParquetDatasetWriteOptions
    .default
    .withTableFormat(ParquetTableFormat.Iceberg)
    .withPartitionBy("bike_type")
    .withWriteCommonMetadata(false)
    .withWriteSuccessMarker(false)
  // A quarter of a year: the second commit adds the next one
  def quarter(n: Int): Seq[MadeUpRepair] =
    val first = LocalDate.of(2026, 1 + n * 3, 1)
    (0 until 120).map { i =>
      val k = i * 7919 % 120
      MadeUpRepair(
        n * 120 + i + 1,
        first.plusDays(i * 3 / 4),
        bikes(k     % 3),
        parts(k / 3 % 5),
        5 + k % 40 * 0.5
      )
    }
  Parquet.writeDataset(root, quarter(0), options)
  Parquet.writeDataset(root, quarter(1), options.withMode(ParquetWriteMode.Append))
  Iceberg.deleteRows(root, ParquetFilter.col("part") === "test")
