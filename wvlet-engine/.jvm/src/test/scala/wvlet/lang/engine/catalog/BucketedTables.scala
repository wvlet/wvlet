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
package wvlet.lang.engine.catalog

import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetDatasetWriteOptions
import wvlet.uni.cloud.parquet.ParquetTableFormat

import java.nio.file.Files
import java.nio.file.Paths
import java.util.Comparator

/** Test tables: Parquet files copied to Iceberg tables with `bucket[N]` partitions of a column */
object BucketedTables:
  /**
    * Write the rows of the Parquet file `parquet` as a new Iceberg table at `path` (replacing what
    * is there) in `buckets` buckets of `column`, in data files of at most `maxRows` rows
    */
  def write(parquet: String, path: String, column: String, buckets: Int, maxRows: Int): Unit =
    val dir = Paths.get(path)
    if Files.exists(dir) then
      Files.walk(dir).sorted(Comparator.reverseOrder()).forEach(Files.delete)
    append(
      parquet,
      path,
      ParquetDatasetWriteOptions
        .default
        .withTableFormat(ParquetTableFormat.Iceberg)
        .withMaxRowsPerFile(maxRows)
        .withBucketBy(column, buckets)
    )

  /** Write the rows of the Parquet file `parquet` to the dataset at `path` as `options` say */
  def append(parquet: String, path: String, options: ParquetDatasetWriteOptions): Unit =
    val catalog = EngineCatalog()
    catalog.registerParquet("t", parquet)
    val source  = catalog.lookup("t", "t").get
    val schema  = source.schema
    val pschema = DataFileWriter.parquetSchemaOf(schema)
    val writer  = Parquet.newDatasetBatchWriter(path, pschema, options)
    try
      source
        .scan(ScanSpec())
        .foreach { b =>
          if b.size > 0 then
            writer.write(DataFileWriter.columnBatchOf(pschema, schema, b))
        }
      writer.close()
    catch
      case e: Throwable =>
        writer.abort()
        throw e

  end append

end BucketedTables
