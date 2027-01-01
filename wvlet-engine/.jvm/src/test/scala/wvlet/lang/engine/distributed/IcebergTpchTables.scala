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
import wvlet.lang.engine.catalog.BucketedTables
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.runtime.PlanAccelerator
import wvlet.uni.cloud.iceberg.Iceberg
import wvlet.uni.cloud.parquet.ParquetDatasetWriteOptions
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.cloud.parquet.ParquetTableFormat
import wvlet.uni.cloud.parquet.ParquetWriteMode
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import scala.jdk.CollectionConverters.*

/**
  * The TPC-H tables of `spec/tpch` as Iceberg tables whose `lineitem` and `orders` have delete
  * files: each was written in two commits with extra rows of negative keys, which a third deleted
  */
object IcebergTpchTables:
  private val deleted = Set("lineitem", "orders")

  // Write the tables to a new folder
  private def write(): Path =
    val dir     = Files.createTempDirectory("wvlet-iceberg-tpch")
    val options = ParquetDatasetWriteOptions
      .default
      .withTableFormat(ParquetTableFormat.Iceberg)
      .withTableProperties(Map("format-version" -> "2"))
    val c = DriverManager.getConnection("jdbc:duckdb:")
    try EngineTPCHBench
        .tables
        .foreach { t =>
          val source = s"spec/tpch/data/${t}.parquet"
          val key    = s"${t.head}_orderkey"
          val parts  =
            if deleted(t) then
              // The rows to delete lie among the others
              (0 until 2).map(i => s"""select * from '${source}' where ${key} % 2 = ${i}
                   |union all
                   |select * replace (-${key} as ${key}) from '${source}' where ${key} % 14 = ${i}
                   |order by abs(${key}), ${key}""".stripMargin)
            else
              Seq(s"select * from '${source}'")
          parts
            .zipWithIndex
            .foreach { (sql, i) =>
              val file = dir.resolve(s"${t}-${i}.parquet").toString
              c.createStatement().execute(s"copy (${sql}) to '${file}' (format parquet)")
              BucketedTables.append(
                file,
                dir.resolve(t).toString,
                if i > 0 then
                  options.withMode(ParquetWriteMode.Append)
                else
                  options
              )
              Files.delete(Path.of(file))
            }
          if deleted(t) then
            val n = Iceberg.deleteRows(dir.resolve(t).toString, ParquetFilter.col(key) < 0L)
            assert(n > 0, s"No rows of ${t} were deleted")
        }
    finally c.close()
    end try
    dir

  end write

  /** The files of the tables, by their names under the folder of all tables */
  def files(): Seq[(String, Array[Byte])] =
    val dir = write()
    try files(dir)
    finally FileSystem.deleteRecursively(IOPath.parse(dir.toString))

  /** The files below `dir`, by their names under it */
  def files(dir: Path): Seq[(String, Array[Byte])] =
    val s = Files.walk(dir)
    try
      s.iterator()
        .asScala
        .filter(Files.isRegularFile(_))
        .map(p => dir.relativize(p).toString -> Files.readAllBytes(p))
        .toVector
    finally s.close()

  /** TPC-H over the tables under `root`, compared with DuckDB over the local Parquet files */
  def conformance(root: String, s3: S3Settings, accelerator: PlanAccelerator): EngineConformance =
    EngineConformance(
      "spec/tpch",
      EngineTPCHBench
        .tables
        .map(t => s"create view ${t} as select * from 'spec/tpch/data/${t}.parquet'"),
      e =>
        EngineTPCHBench
          .tables
          .foreach(t => e.catalog.register(ParquetSource(t, s"${root}/${t}", s3 = s3))),
      OptimizerOptions(),
      Some(accelerator)
    )

end IcebergTpchTables
