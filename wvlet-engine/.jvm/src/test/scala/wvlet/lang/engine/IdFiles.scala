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

import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager

/** Writes Parquet files of consecutive ids, and reads the ids back from a table of them */
trait IdFiles extends QueryPlans:
  this: UniTest =>

  protected def clean(p: Path): Unit = FileSystem.deleteRecursively(IOPath.parse(p.toString))

  /**
    * Write ids [from, from + rows) with a few more columns, and `extra` ones, in row groups of 2048
    */
  protected def write(path: Path, from: Int, rows: Int, extra: String = ""): Unit =
    Files.createDirectories(path.getParent)
    Class.forName("org.duckdb.DuckDBDriver")
    val conn = DriverManager.getConnection("jdbc:duckdb:")
    try
      val st = conn.createStatement()
      try st.execute(s"""copy (
             |  select
             |    range::bigint as id,
             |    (range % 7)::integer as k,
             |    case when range % 11 = 0 then null else 'm' || (range % 5) end as mode${extra}
             |  from range(${from}, ${from + rows})
             |) to '${path}' (format parquet, row_group_size 2048)""".stripMargin)
      finally st.close()
    finally
      conn.close()

  /** The rows of a flow query, sorted */
  protected def rows(e: WvletEngine, query: String): Seq[String] =
    withUnexpandedFlow(query) { q =>
      e.execute(q).rows.map(_.mkString(",")).toSeq.sorted
    }

  /** The ids of a scan, which reads them as its first column */
  protected def ids(src: ParquetSource, spec: ScanSpec): Seq[Long] =
    src
      .scan(spec)
      .flatMap(b => (0 until b.size).map(i => b.column(0).get(i).asInstanceOf[Long]))
      .toSeq

end IdFiles
