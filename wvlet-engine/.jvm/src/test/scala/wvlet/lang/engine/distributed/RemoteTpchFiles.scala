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
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.runtime.PlanAccelerator
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager

/**
  * The TPC-H tables of `spec/tpch` as remote Parquet files: `lineitem` and `orders` as globs of two
  * files each, and the others as single files
  */
object RemoteTpchFiles:
  private val globs = Set("lineitem", "orders")

  /** The files, by their names under the root that serves them */
  def files(): Seq[(String, Array[Byte])] =
    val dir = Files.createTempDirectory("wvlet-remote-tpch")
    try EngineTPCHBench
        .tables
        .flatMap { t =>
          val source = s"spec/tpch/data/${t}.parquet"
          if globs(t) then
            val key = s"${t.head}_orderkey"
            (0 until 2).map { i =>
              val p = dir.resolve(s"${t}-${i}.parquet")
              val c = DriverManager.getConnection("jdbc:duckdb:")
              try c
                  .createStatement()
                  .execute(
                    s"copy (from '${source}' where ${key} % 2 = ${i}) to '${p}' (format parquet)"
                  )
              finally c.close()
              s"${t}/part-${i}.parquet" -> Files.readAllBytes(p)
            }
          else
            Seq(s"${t}.parquet" -> Files.readAllBytes(Path.of(source)))
        }
    finally FileSystem.deleteRecursively(IOPath.parse(dir.toString))

  /** TPC-H over the files under `root`, compared with DuckDB over the local ones */
  def conformance(root: String, s3: S3Settings, accelerator: PlanAccelerator): EngineConformance =
    EngineConformance(
      "spec/tpch",
      EngineTPCHBench
        .tables
        .map(t => s"create view ${t} as select * from 'spec/tpch/data/${t}.parquet'"),
      e =>
        EngineTPCHBench
          .tables
          .foreach { t =>
            val path =
              if globs(t) then
                s"${root}/${t}/*.parquet"
              else
                s"${root}/${t}.parquet"
            e.catalog.register(ParquetSource(t, path, s3 = s3))
          },
      OptimizerOptions(),
      Some(accelerator)
    )

end RemoteTpchFiles
