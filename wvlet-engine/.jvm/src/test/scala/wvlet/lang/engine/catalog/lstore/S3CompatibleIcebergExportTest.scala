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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

import java.sql.DriverManager
import scala.util.Using
import scala.util.control.NonFatal

/**
  * An L-Store Iceberg export on a real S3 API, read back by DuckDB's `iceberg_scan` over S3. Runs
  * only when `WVLET_LSTORE_S3_TEST` names a prefix (`s3://bucket/prefix`) and
  * `WVLET_LSTORE_S3_ENDPOINT` the service, as `S3CompatibleStoreTest` does; credentials come from
  * the AWS environment. The test deletes what it writes
  */
class S3CompatibleIcebergExportTest extends UniTest with wvlet.uni.log.LogSupport:
  private val prefix   = sys.env.get("WVLET_LSTORE_S3_TEST")
  private val endpoint = sys.env.get("WVLET_LSTORE_S3_ENDPOINT")
  private val region   = sys.env.getOrElse("AWS_REGION", "us-east-1")

  private def sqlString(s: String): String = s"'${s.replace("'", "''")}'"

  // The rows DuckDB reads from the Iceberg table at `path`, or None when its extensions can't load
  private def duckdb(path: String, columns: String): Option[Seq[Seq[String]]] =
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { conn =>
      Using.resource(conn.createStatement()) { stmt =>
        val loaded =
          try
            Seq("httpfs", "iceberg").foreach { e =>
              stmt.execute(s"install ${e}")
              stmt.execute(s"load ${e}")
            }
            true
          catch
            case NonFatal(e) =>
              warn(s"DuckDB's httpfs or iceberg extension is not available: ${e.getMessage}")
              false
        Option.when(loaded) {
          val url     = endpoint.get
          val host    = url.replaceFirst("^https?://", "").stripSuffix("/")
          val options =
            Seq(
              "TYPE s3",
              s"KEY_ID ${sqlString(sys.env.getOrElse("AWS_ACCESS_KEY_ID", ""))}",
              s"SECRET ${sqlString(sys.env.getOrElse("AWS_SECRET_ACCESS_KEY", ""))}",
              s"REGION ${sqlString(region)}",
              s"ENDPOINT ${sqlString(host)}",
              "URL_STYLE 'path'",
              s"USE_SSL ${!url.startsWith("http://")}"
            ) ++ sys.env.get("AWS_SESSION_TOKEN").map(t => s"SESSION_TOKEN ${sqlString(t)}")
          stmt.execute(s"create secret lstore (${options.mkString(", ")})")
          val rs   = stmt.executeQuery(s"select ${columns} from iceberg_scan(${sqlString(path)})")
          val n    = rs.getMetaData.getColumnCount
          val rows = Seq.newBuilder[Seq[String]]
          while rs.next() do
            rows += (1 to n).map(i => String.valueOf(rs.getObject(i)))
          rows.result().sorted(using Ordering.by(_.mkString("|")))
        }
      }
    }

  test("should read an export on S3 through DuckDB's iceberg_scan with the engine's rows") {
    if prefix.isEmpty || endpoint.isEmpty then
      skip("Set WVLET_LSTORE_S3_TEST and WVLET_LSTORE_S3_ENDPOINT to run")
    val uri     = s"${prefix.get.stripSuffix("/")}/${ULID.newULIDString.toLowerCase}"
    val options = DatabaseStoreOptions
      .default
      .withEndpoint(endpoint.get)
      .withPathStyle(true)
      .withRegion(region)
    val storage = LogDatabases.storage(uri, options)
    try
      val w      = new LogWarehouse(uri, LogCatalog.create(storage))
      val schema = Schema(IndexedSeq(Field("id", PType.Int64), Field("name", PType.Str)))
      def batch(rows: (Long, String)*): Seq[Batch] = Seq(
        Batch(
          Array(
            Vec.fromValues(PType.Int64, rows.map(_._1)),
            Vec.fromValues(PType.Str, rows.map(_._2))
          ),
          rows.size
        )
      )
      w.replace("t", schema, batch(1L -> "a", 2L -> "b"))
      w.refresh()
      w.append("t", schema, batch(3L -> "c"))
      w.refresh()
      def rowsOf(t: String): Seq[Seq[String]] = w
        .table(t)
        .scan(ScanSpec())
        .flatMap(b => (0 until b.size).map(i => Seq(b.column(0).get(i), b.column(1).get(i))))
        .map(_.map(String.valueOf))
        .toSeq
        .sorted(using Ordering.by(_.mkString("|")))
      val r = w.exportIceberg("t")
      r.path shouldBe s"${uri}/iceberg/t"
      rowsOf("t").size shouldBe 3
      duckdb(r.path, "id, name") match
        case None =>
          skip("DuckDB's httpfs or iceberg extension is not available")
        case Some(rows) =>
          rows shouldBe rowsOf("t")
          info(s"DuckDB read ${rows.size} rows of ${r.path} (${r.files} files)")
      // A write refreshes the export, which replaces its metadata on S3
      w.append("t", schema, batch(4L -> "d"))
      w.refresh()
      w.refreshIcebergExport("t").map(_.version) shouldBe Seq(w.catalog.head)
      duckdb(r.path, "id, name") shouldBe Some(rowsOf("t"))
      rowsOf("t").size shouldBe 4
    finally
      try
        storage.deleteAll(storage.list("", limit = Int.MaxValue))
      catch
        case NonFatal(e) =>
          warn(s"Couldn't delete ${uri}: ${e.getMessage}")
    end try
  }

end S3CompatibleIcebergExportTest
