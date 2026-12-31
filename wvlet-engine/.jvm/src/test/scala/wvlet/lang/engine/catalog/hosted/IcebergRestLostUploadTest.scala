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
import wvlet.lang.engine.Drop
import wvlet.lang.engine.DroppingProxy
import wvlet.lang.engine.catalog.RemoteFiles
import wvlet.lang.engine.catalog.RemoteS3TestConfig
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.distributed.PublishResult
import wvlet.lang.engine.distributed.WriteFiles
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import scala.jdk.CollectionConverters.*

/** Writes to an Iceberg REST catalog's table while S3 loses the connections of uploads */
class IcebergRestLostUploadTest extends UniTest:
  private val fake  = FakeIcebergRest()
  private val proxy = DroppingProxy(fake.s3.port)

  override def afterAll: Unit =
    proxy.close()
    fake.close()

  private val longs                 = Schema(IndexedSeq(Field("id", PType.Int64)))
  private def rows(xs: Long*)       = Seq(Batch(Array(Vec.fromValues(PType.Int64, xs)), xs.size))
  private def isData(p: String)     = p.contains("/wh/t/data/") && p.endsWith(".parquet")
  private def isManifest(p: String) = p.matches(".*/wh/t/metadata/[0-9a-f-]+-m0\\.avro")
  private def isList(p: String)     = p.matches(".*/wh/t/metadata/snap-.*\\.avro")
  private def isMarker(p: String)   = p.endsWith(".writing")
  private val Id                    = "01LOSTMARKER"
  private def markers: Seq[String]  = fake.s3.objects.keySet.asScala.filter(isMarker).toSeq
  private val drops: Seq[Drop]      = Seq(Drop.BeforeSending, Drop.BeforeAnswer)
  // The error of the lost connection is told, or is a cause of what is
  private def loses(e: Throwable): Unit =
    val told = Iterator.iterate(e)(_.getCause).takeWhile(_ != null).mkString("\n")
    Seq("closed", "reset", "Broken pipe", "received no bytes", "SocketException").filter(
      told.contains
    ) match
      case Nil =>
        fail(s"Not a lost connection: ${told}")
      case _ =>

  private def withCatalog[A](vended: Boolean)(body: HostedCatalog => A): A =
    fake.reset()
    fake.vend = vended
    fake.endpoint = proxy.url
    proxy.drop = (_, _) => None
    proxy.requests.clear()
    RemoteFiles.clear()
    val s3  = S3Settings.default.withRegion("us-east-1").withEndpoint(proxy.url).withPathStyle(true)
    val own =
      if vended then
        Map.empty[String, Any]
      else
        Map[String, Any](
          "storageCredentials" -> "aws",
          "s3Region"           -> "us-east-1",
          "s3Endpoint"         -> proxy.url,
          "s3PathStyle"        -> true
        )
    RemoteS3TestConfig.withFakeWrites(s3) {
      val c = HostedCatalog.of(
        ConnectorConfig("lake", `type` = "iceberg_rest", properties = own + ("uri" -> fake.uri))
      )
      try body(c)
      finally c.close()
    }

  /** Loses the next `n` uploads of files that `what` picks */
  private def lose(n: Int, how: Drop)(what: String => Boolean): Unit =
    val left = AtomicInteger(n)
    proxy.requests.clear()
    proxy.drop =
      (method, path) =>
        Option.when(method == "PUT" && what(path) && left.getAndDecrement() > 0)(how)

  private def ids(c: HostedCatalog): Seq[Long] =
    c.find("sales", "t", "t")
      .get
      .scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(b.column(0).get(_).toString.toLong))
      .toSeq
      .sorted

  for
    how          <- drops
    (name, what) <- Seq[(String, String => Boolean)](
      "marker"        -> isMarker,
      "data file"     -> isData,
      "manifest"      -> isManifest,
      "manifest list" -> isList
    )
  do
    test(s"should append once when the connection of a ${name} is lost ${how}") {
      withCatalog(vended = false) { c =>
        c.writer.createWith("sales", "t", longs, rows(1, 2)) shouldBe true
        lose(1, how)(what)
        c.writer.append("sales", "t", longs, rows(3))
        proxy.count("PUT", what) shouldBe 2
        ids(c) shouldBe Seq(1L, 2L, 3L)
        markers shouldBe Nil
      }
    }

  test("should append once with vended credentials when the connection of a manifest is lost") {
    for how <- drops do
      withCatalog(vended = true) { c =>
        c.writer.createWith("sales", "t", longs, rows(1, 2)) shouldBe true
        lose(1, how)(isManifest)
        c.writer.append("sales", "t", longs, rows(3))
        proxy.count("PUT", isManifest) shouldBe 2
        ids(c) shouldBe Seq(1L, 2L, 3L)
      }
  }

  test("should give up after 4 lost uploads of a file, and leave the table as it was") {
    withCatalog(vended = false) { c =>
      c.writer.createWith("sales", "t", longs, rows(1, 2)) shouldBe true
      lose(100, Drop.BeforeSending)(isManifest)
      loses(intercept[WvletLangException](c.writer.append("sales", "t", longs, rows(3))))
      proxy.count("PUT", isManifest) shouldBe 4
      ids(c) shouldBe Seq(1L, 2L)
    }
  }

  test("should give up after 4 lost uploads of a marker, and leave the table as it was") {
    withCatalog(vended = false) { c =>
      c.writer.createWith("sales", "t", longs, rows(1, 2)) shouldBe true
      lose(100, Drop.BeforeSending)(isMarker)
      loses(intercept[Exception](c.writer.append("sales", "t", longs, rows(3))))
      proxy.count("PUT", isMarker) shouldBe 4
      ids(c) shouldBe Seq(1L, 2L)
    }
  }

  test("should not send a marker again once its query is cancelled") {
    withCatalog(vended = false) { c =>
      c.writer.createWith("sales", "t", longs, rows(1, 2)) shouldBe true
      proxy.requests.clear()
      val e = intercept[WvletLangException] {
        QueryToken.asQuery { token =>
          proxy.drop =
            (method, path) =>
              Option.when(method == "PUT" && isMarker(path)) {
                token.cancel()
                Drop.BeforeSending
              }
          c.writer.append("sales", "t", longs, rows(3))
        }
      }
      // A cancelled query leaves the interrupt flag to its caller
      Thread.interrupted() shouldBe true
      e.statusCode shouldBe StatusCode.QUERY_CANCELLED
      proxy.count("PUT", isMarker) shouldBe 1
      ids(c) shouldBe Seq(1L, 2L)
    }
  }

  // Appends row 3 as write `Id`, as a coordinator does, which may take it over from another one
  private def coordinate(c: HostedCatalog, attempt: Int)(
      beforePublish: => Unit = ()
  ): PublishResult =
    val t = c.writer.fileTarget("sales", "t", Id, append = true, ifNotExists = false)
    try
      val sink  = t.sink(longs, longs.fields.indices)
      val files = sink.write(WriteFiles.prefix(Id, 0, attempt), longs, rows(3).iterator)
      t.share()
      beforePublish
      // The version that the journal has for all coordinators, from before any of them published
      t.publish(0L, files)
    finally
      t.close()

  for how <- drops do
    test(s"should append once when a marker lost ${how} comes after another coordinator's write") {
      withCatalog(vended = false) { c =>
        c.writer.createWith("sales", "t", longs, rows(1, 2)) shouldBe true
        val other = AtomicReference(Option.empty[Either[Throwable, PublishResult]])
        val once  = AtomicInteger(1)
        proxy.requests.clear()
        proxy.drop =
          (method, path) =>
            Option.when(method == "PUT" && isMarker(path) && once.getAndDecrement() > 0) {
              // The other one commits and deletes the marker before this one is sent again
              other.set(
                Some(
                  try
                    Right(coordinate(c, attempt = 1)())
                  catch
                    case e: Throwable =>
                      Left(e)
                )
              )
              how
            }
        var seen = Seq.empty[String]
        coordinate(c, attempt = 0) {
          seen = markers
        } shouldBe PublishResult.Committed
        other.get shouldBe Some(Right(PublishResult.Committed))
        seen.size shouldBe 1
        proxy.count("PUT", isMarker) shouldBe 3
        ids(c) shouldBe Seq(1L, 2L, 3L)
        markers shouldBe Nil
      }
    }

  end for

  test("should not mind a marker that lands after its write ended") {
    withCatalog(vended = false) { c =>
      c.writer.createWith("sales", "t", longs, rows(1, 2)) shouldBe true
      coordinate(c, attempt = 0)() shouldBe PublishResult.Committed
      val late = s"/bucket/wh/t/data/${Id}.writing"
      fake.s3.put(late, Array.emptyByteArray, None)
      markers shouldBe Seq(late)
      ids(c) shouldBe Seq(1L, 2L, 3L)
      c.writer.append("sales", "t", longs, rows(4))
      ids(c) shouldBe Seq(1L, 2L, 3L, 4L)
      // A coordinator that goes on with the ended write finds its commit
      coordinate(c, attempt = 1)() shouldBe PublishResult.Committed
      ids(c) shouldBe Seq(1L, 2L, 3L, 4L)
      markers shouldBe Nil
    }
  }

  test("should refuse a table created again, also when a late marker lands in its folder") {
    withCatalog(vended = false) { c =>
      c.writer.createWith("sales", "t", longs, rows(1, 2)) shouldBe true
      coordinate(c, attempt = 0) {
        c.writer.drop("sales", "t") shouldBe true
        c.writer.createWith("sales", "t", longs, rows(7)) shouldBe true
        fake.s3.put(s"/bucket/wh/t/data/${Id}.writing", Array.emptyByteArray, None)
      } shouldMatch { case PublishResult.NotSent(e) =>
        e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
      }
      ids(c) shouldBe Seq(7L)
    }
  }

  test("should upload uni's own data files once, whose short names another writer may use") {
    withCatalog(vended = true) { c =>
      c.writer.createWith("sales", "t", longs, rows(1, 2)) shouldBe true
      lose(1, Drop.BeforeSending)(isData)
      loses(intercept[Exception](c.writer.append("sales", "t", longs, rows(3))))
      proxy.count("PUT", isData) shouldBe 1
    }
  }

  test("should tell the files that only one commit names") {
    val uuid = "0b0e7a52-8a34-4c67-9d5e-0123456789ab"
    val m    = "https://b.s3.amazonaws.com/wh/t/metadata"
    for n <- Seq(s"${uuid}-m0", s"${uuid}-d12", s"${uuid}-r2-0", s"snap-12345-1-${uuid}") do
      IcebergRestTables.isNewFile(s"${m}/${n}.avro") shouldBe true
    for n <- Seq(
        "v3.metadata.json",
        s"00001-${uuid}.metadata.json",
        "version-hint.text",
        "manifest.avro",
        "snap-12345-1-abc.avro",
        s"${uuid}-m0.avro/x"
      )
    do
      IcebergRestTables.isNewFile(s"${m}/${n}") shouldBe false
    IcebergRestTables.isNewFile(s"https://b/wh/t/data/${uuid}-m0.avro") shouldBe false
    IcebergRestTables.isNewFile("https://b/wh/t/data/part-0123abcd-00000.parquet") shouldBe false
  }

end IcebergRestLostUploadTest
