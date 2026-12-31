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
package wvlet.lang.engine.catalog.hosted

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.engine.catalog.DataFileWriter
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.lang.engine.catalog.IcebergWriter
import wvlet.lang.engine.catalog.RemoteFiles
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableRead
import wvlet.lang.engine.vector.*
import wvlet.uni.cloud.iceberg.Iceberg
import wvlet.uni.cloud.iceberg.IcebergRestCatalog
import wvlet.uni.cloud.iceberg.IcebergRestConfig
import wvlet.uni.cloud.iceberg.IcebergSnapshotConflict
import wvlet.uni.cloud.iceberg.IcebergTableId
import wvlet.uni.cloud.parquet.ParquetDatasetWriteOptions
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.cloud.parquet.ParquetSchema
import wvlet.uni.cloud.parquet.ParquetType
import wvlet.uni.cloud.parquet.ParquetWriteMode
import wvlet.uni.test.UniTest

import scala.jdk.CollectionConverters.*

/** Commits to an Iceberg REST catalog */
class IcebergRestWriterTest extends UniTest:
  private val fake = FakeIcebergRest()

  override def afterAll: Unit = fake.close()

  private val columns = Schema(IndexedSeq(Field("id", PType.Int64), Field("place", PType.Str)))

  private def rows(rs: (Long, String)*): Seq[Batch] =
    val ids    = VecBuilder(PType.Int64, rs.size)
    val places = VecBuilder(PType.Str, rs.size)
    rs.foreach { (i, p) =>
      ids.add(i)
      places.add(p)
    }
    Seq(Batch(Array(ids.result(), places.result()), rs.size))

  private def withCatalog[A](properties: (String, Any)*)(body: HostedCatalog => A): A =
    val c = HostedCatalog.of(
      ConnectorConfig(
        name = "lake",
        `type` = "iceberg_rest",
        properties = Map[String, Any]("uri" -> fake.uri) ++ properties
      )
    )
    try body(c)
    finally c.close()

  private def fresh(): Unit =
    fake.reset()
    RemoteFiles.clear()

  private def idsOf(c: HostedCatalog): Seq[Long] =
    c.find("sales", "t", "t")
      .get
      .scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(b.column(0).get(_).toString.toLong))
      .toSeq
      .sorted

  private def fails(code: StatusCode)(body: => Any): String =
    val e = intercept[WvletLangException](body)
    if e.statusCode != code then
      fail(s"Expected ${code}, but got ${e.statusCode}: ${e.getMessage}")
    e.getMessage

  private def partitioned(schema: ParquetSchema): Unit =
    val client = IcebergRestCatalog(IcebergRestConfig().withUri(fake.uri).withVendedCredentials)
    try client.createTable(
        IcebergTableId.of("sales", "t"),
        schema,
        ParquetDatasetWriteOptions.default.withPartitionBy("place")
      )
    finally client.close()

  test("should keep the rows of another writer that commits first") {
    fresh()
    withCatalog() { c =>
      c.writer.replace("sales", "t", columns, rows(1L -> "a"))
      fake.beforeCommit =
        () => withCatalog()(_.writer.append("sales", "t", columns, rows(2L -> "b")))
      c.writer.append("sales", "t", columns, rows(3L -> "c"))
      idsOf(c) shouldBe Seq(1L, 2L, 3L)
    }
  }

  test("should not write twice when the answer to a commit is lost") {
    fresh()
    withCatalog() { c =>
      c.writer.replace("sales", "t", columns, rows(1L -> "a"))
      fake.commitStatus = Some(504)
      c.writer.append("sales", "t", columns, rows(2L -> "b"))
      idsOf(c) shouldBe Seq(1L, 2L)
    }
  }

  test("should keep the files of a commit whose outcome stays unknown") {
    fresh()
    withCatalog() { c =>
      c.writer.replace("sales", "t", columns, rows(1L -> "a"))
      fake.commitStatus = Some(504)
      fake.afterCommit = () => fake.errors = Map("/tables/t" -> (503, "down"))
      fails(StatusCode.QUERY_EXECUTION_FAILURE)(
        c.writer.append("sales", "t", columns, rows(2L -> "b"))
      )
      fake.errors = Map.empty
      // The commit landed
      idsOf(c) shouldBe Seq(1L, 2L)
    }
  }

  test("should not call a save of a table to itself a conflict when its outcome stays unknown") {
    fresh()
    withCatalog() { c =>
      c.writer.replace("sales", "t", columns, rows(1L -> "a"))
      val reads =
        c.find("sales", "t", "lake.sales.t")
          .collect { case t: HostedTable =>
            t.read
          }
          .toSeq
      reads.size shouldBe 1
      fake.commitStatus = Some(504)
      fake.afterCommit = () => fake.errors = Map("/tables/t" -> (503, "down"))
      fails(StatusCode.QUERY_EXECUTION_FAILURE)(
        c.writer.replace("sales", "t", columns, rows(2L -> "b"), reads)
      ) shouldContain "may or may not have landed"
      fake.errors = Map.empty
      idsOf(c) shouldBe Seq(2L)
    }
  }

  test("should give a replaced table the columns of the new rows") {
    fresh()
    withCatalog() { c =>
      c.writer.replace("sales", "t", columns, rows(1L -> "a"))
      val ids = Schema(columns.fields.take(1))
      c.writer
        .replace("sales", "t", ids, rows(2L -> "b").map(b => Batch(b.columns.take(1), b.size)))
      c.columns("sales", "t").get.names shouldBe Seq("id")
      idsOf(c) shouldBe Seq(2L)
    }
  }

  test("should conflict when another writer appends before a commit that changes the columns") {
    fresh()
    withCatalog() { c =>
      c.writer.replace("sales", "t", columns, rows(1L -> "a"))
      val reads =
        c.find("sales", "t", "lake.sales.t")
          .collect { case t: HostedTable =>
            t.read
          }
          .toSeq
      val ids   = Schema(columns.fields.take(1))
      val batch = rows(3L -> "c").map(b => Batch(b.columns.take(1), b.size))
      fake.beforeCommit =
        () => withCatalog()(_.writer.append("sales", "t", columns, rows(2L -> "b")))
      fails(StatusCode.COMMIT_CONFLICT)(c.writer.replace("sales", "t", ids, batch, reads))
      idsOf(c) shouldBe Seq(1L, 2L)
      c.columns("sales", "t").get.names shouldBe columns.names
      // The file of the refused commit is gone, and those of the first two writes stay
      fake.s3.objects.keySet.asScala.count(_.contains("/wh/t/data/")) shouldBe 2
    }
  }

  private def client[A](body: IcebergRestCatalog => A): A =
    val c = IcebergRestCatalog(IcebergRestConfig().withUri(fake.uri).withVendedCredentials)
    try body(c)
    finally c.close()

  private def readsOf(c: HostedCatalog): Seq[TableRead] =
    c.find("sales", "t", "lake.sales.t")
      .collect { case t: HostedTable =>
        t.read
      }
      .toSeq

  // As an engine that deletes merge-on-read does: a delete file, and the data file stays
  test("should keep a delete that another engine commits just before a save of a table to itself") {
    fresh()
    withCatalog() { c =>
      c.writer.replace("sales", "t", columns, rows(1L -> "a", 2L -> "b"))
      val reads = readsOf(c)
      fake.beforeCommit =
        () =>
          client(
            _.deleteRows(IcebergTableId.of("sales", "t"), ParquetFilter.col("id") === 2L)
          ) shouldBe 1L
      fails(StatusCode.COMMIT_CONFLICT)(
        c.writer.replace("sales", "t", columns, rows(1L -> "a", 2L -> "b"), reads)
      )
      idsOf(c) shouldBe Seq(1L)
    }
  }

  test("should keep rows appended just before a save of a table to itself") {
    fresh()
    withCatalog() { c =>
      c.writer.replace("sales", "t", columns, rows(1L -> "a"))
      val reads = readsOf(c)
      fake.beforeCommit =
        () => withCatalog()(_.writer.append("sales", "t", columns, rows(2L -> "b")))
      c.writer.replace("sales", "t", columns, rows(3L -> "c"), reads)
      idsOf(c) shouldBe Seq(2L, 3L)
    }
  }

  // Not only by reading the table again, which may fail
  test("should call a snapshot conflict from uni a commit conflict") {
    val root     = java.nio.file.Files.createTempDirectory("iceberg-conflict").toString
    val conflict = intercept[IcebergSnapshotConflict](
      Iceberg.newFileCommit(
        root,
        DataFileWriter.parquetSchemaOf(columns),
        IcebergWriter.optionsOf(ParquetWriteMode.Overwrite).withExpectedSnapshot(Some(1L))
      )
    )
    fails(StatusCode.COMMIT_CONFLICT)(
      CatalogRequests("Iceberg REST catalog").explained("write table t")(throw conflict)
    ) shouldContain "write table t"
  }

  test("should not replace a table that another writer creates first") {
    fresh()
    withCatalog() { c =>
      fake.beforeCommit =
        () => withCatalog()(_.writer.replace("sales", "t", columns, rows(1L -> "a")))
      c.writer.createWith("sales", "t", columns, rows(2L -> "b")) shouldBe false
      c.writer.createWith("sales", "t", columns, rows(3L -> "c")) shouldBe false
      idsOf(c) shouldBe Seq(1L)
      c.writer.drop("sales", "t") shouldBe true
      c.writer.createWith("sales", "t", columns, rows(2L -> "b")) shouldBe true
    }
  }

  test("should write only where it would read, and tell a wrong uri from a missing table") {
    fresh()
    withCatalog()(_.writer.replace("sales", "t", columns, rows(1L -> "a")))
    val puts = fake.s3.count("PUT")
    fake.endpoint = "http://minio.internal:9000"
    withCatalog()(c =>
      fails(StatusCode.NOT_IMPLEMENTED)(
        c.writer.replace("sales", "t", columns, rows(2L -> "b"))
      ) shouldContain "https"
    )
    // Also when the connector names an endpoint, which the one that comes with the keys replaces
    withCatalog("s3Endpoint" -> fake.s3.url)(c =>
      fails(StatusCode.NOT_IMPLEMENTED)(
        c.writer.replace("sales", "t", columns, rows(2L -> "b"))
      ) shouldContain "https"
    )
    fake.s3.count("PUT") shouldBe puts
    withCatalog("uri" -> s"${fake.uri}/wrong") { c =>
      fails(StatusCode.CATALOG_NOT_FOUND)(c.writer.drop("sales", "t"))
      fails(StatusCode.CATALOG_NOT_FOUND)(c.writer.append("sales", "t", columns, rows(1L -> "a")))
    }
  }

  test("should write to the plain http endpoint that the connector names") {
    fresh()
    // The catalog names none. This one is the same server, but not a loopback address by its name
    fake.endpoint = ""
    val own = fake.s3.url.replace("localhost", "0.0.0.0")
    own shouldContain "http://0.0.0.0:"
    Seq(own, s"${own}/").foreach { url =>
      withCatalog("s3Endpoint" -> url) { c =>
        c.writer.replace("sales", "t", columns, rows(1L -> "a"))
        c.writer.append("sales", "t", columns, rows(2L -> "b"))
        idsOf(c) shouldBe Seq(1L, 2L)
        c.writer.createWith("sales", s"new${url.length}", columns, rows(1L -> "a")) shouldBe true
      }
    }
    val puts = fake.s3.count("PUT")
    // One that the catalog sends must be https, whatever the connector names
    fake.endpoint = "http://minio.internal:9000"
    withCatalog("s3Endpoint" -> own)(c =>
      fails(StatusCode.NOT_IMPLEMENTED)(
        c.writer.append("sales", "t", columns, rows(3L -> "c"))
      ) shouldContain "https"
    )
    // The write learns the endpoint of a table that it creates only from the catalog's answer
    Seq(Seq("s3Endpoint" -> own), Nil).foreach { settings =>
      withCatalog(settings*)(c =>
        Seq[() => Any](
          () => c.writer.createWith("sales", "refused", columns, rows(1L -> "a")),
          () => c.writer.append("sales", "refused", columns, rows(1L -> "a")),
          () => c.writer.replace("sales", "refused", columns, rows(1L -> "a"))
        ).foreach(write => fails(StatusCode.NOT_IMPLEMENTED)(write()) shouldContain "https")
      )
    }
    // A server never writes with the catalog's keys
    fake.endpoint = ""
    val before = RemoteAccess.policy
    try
      RemoteAccess.setProcessPolicy(RemoteAccessPolicy.allowPrefixes(Seq("s3://bucket/")))
      withCatalog("s3Endpoint" -> own)(c =>
        fails(StatusCode.PERMISSION_DENIED)(
          c.writer.append("sales", "t", columns, rows(3L -> "c"))
        ) shouldContain "server"
      )
    finally
      RemoteAccess.setProcessPolicy(before)
    fake.s3.count("PUT") shouldBe puts
  }

  test("should keep a table's partitions") {
    fresh()
    partitioned(
      ParquetSchema
        .builder("t")
        .optional("id", ParquetType.INT64)
        .optional("place", ParquetType.STRING)
        .build()
    )
    withCatalog() { c =>
      c.writer.append("sales", "t", columns, rows(1L -> "a", 2L -> "b"))
      c.writer.replace("sales", "t", columns, rows(3L -> "a", 4L -> "b"))
      idsOf(c) shouldBe Seq(3L, 4L)
    }
    fake.s3.objects.keySet.asScala.count(_.contains("/wh/t/data/place%3Da/")) shouldBe 2
  }

  test("should say why a write fails before it uploads") {
    fresh()
    partitioned(
      ParquetSchema
        .builder("t")
        .required("id", ParquetType.INT64)
        .optional("place", ParquetType.STRING)
        .build()
    )
    withCatalog("auth" -> "token", "token" -> "t0ken-value") { c =>
      fails(StatusCode.QUERY_EXECUTION_FAILURE)(
        c.writer.append("sales", "t", columns, rows(1L -> "a"))
      ) shouldContain "required"
      fake.errors = Map("/tables/u" -> (403, "refused t0ken-value"))
      val m =
        fails(StatusCode.PERMISSION_DENIED)(
          c.writer.replace("sales", "u", columns, rows(1L -> "a"))
        )
      m shouldContain "refused"
      m shouldNotContain "t0ken"
    }
    fake.s3.objects.keySet.asScala.exists(_.contains("/wh/t/data/")) shouldBe false
  }

  test("should write only with the credentials that the catalog gives") {
    fresh()
    fake.vend = false
    withCatalog()(c =>
      fails(StatusCode.UNAUTHENTICATED)(c.writer.replace("sales", "t", columns, rows(1L -> "a")))
    )
    fake.s3.count("PUT") shouldBe 0
  }

end IcebergRestWriterTest
