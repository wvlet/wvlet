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

import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LogFileInfo
import wvlet.lang.lstore.LogValue.LongValue
import wvlet.lang.lstore.ObjectLogStorage
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/**
  * L-Store on a real S3 API, such as a local S3-compatible server in CI: conditional puts, commits
  * of racing catalogs, open without listing, expiry, and garbage collection. Runs only when
  * `WVLET_LSTORE_S3_TEST` names a prefix (`s3://bucket/prefix`) and `WVLET_LSTORE_S3_ENDPOINT` the
  * service; credentials come from the AWS environment. Each test writes under a new folder of the
  * prefix and deletes it
  */
class S3CompatibleStoreTest extends UniTest with wvlet.uni.log.LogSupport:
  private val prefix   = sys.env.get("WVLET_LSTORE_S3_TEST")
  private val endpoint = sys.env.get("WVLET_LSTORE_S3_ENDPOINT")

  private class Counted(s: ObjectLogStorage, val uri: String)
      extends ObjectLogStorage(s.store, ObjectUri.parse(uri), LogCatalog.parallelCalls):
    val listings = AtomicInteger()
    override def list(prefix: String, after: Option[String], limit: Int): Seq[String] =
      listings.incrementAndGet()
      super.list(prefix, after, limit)

    override def listInfo(prefix: String): Seq[(String, Option[LogFileInfo])] =
      listings.incrementAndGet()
      super.listInfo(prefix)

    override def listInfoWhere(prefix: String)(
        keep: (String, Option[LogFileInfo]) => Boolean
    ): Seq[(String, Option[LogFileInfo])] =
      listings.incrementAndGet()
      super.listInfoWhere(prefix)(keep)

  private def withDatabase[A](body: Counted => A): A =
    if prefix.isEmpty || endpoint.isEmpty then
      skip("Set WVLET_LSTORE_S3_TEST and WVLET_LSTORE_S3_ENDPOINT to run")
    val uri     = s"${prefix.get.stripSuffix("/")}/${ULID.newULIDString.toLowerCase}"
    val options = DatabaseStoreOptions
      .default
      .withEndpoint(endpoint.get)
      .withPathStyle(true)
      .withRegion(sys.env.getOrElse("AWS_REGION", "us-east-1"))
    val storage =
      LogDatabases.storage(uri, options) match
        case s: ObjectLogStorage =>
          Counted(s, uri)
        case other =>
          fail(s"${uri} is not an object store: ${other}")
    try body(storage)
    finally
      try
        storage.deleteAll(storage.list("", limit = Int.MaxValue))
      catch
        case NonFatal(e) =>
          warn(s"Couldn't delete ${uri}: ${e.getMessage}")

  private def file(path: String, i: Int): DataFile = DataFile(
    path,
    1,
    1,
    Seq(ColumnStats(0, LongValue(i), LongValue(i), 0))
  )

  private def newTable(c: LogCatalog): LogId =
    c.commit(Seq(CreateTable("t", Seq(ColumnDef("c0", "long")))))
    c.latest.tableId("t").get

  private def later: Long = System.currentTimeMillis() + 4L * 24 * 3600 * 1000

  test("should create an object only once with conditional puts, among racing writers") {
    withDatabase { s =>
      s.putIfAbsent("r/a", Array[Byte](1)) shouldBe true
      s.putIfAbsent("r/a", Array[Byte](2)) shouldBe false
      s.read("r/a").map(_.toSeq) shouldBe Some(Seq[Byte](1))
      val won = LogCatalog.parallelCalls(8)(i => s.putIfAbsent("r/b", Array(i.toByte)))
      won.count(identity) shouldBe 1
    }
  }

  test("should keep every commit of catalogs racing on one log") {
    withDatabase { s =>
      val t        = newTable(LogCatalog.create(s))
      val catalogs = (0 until 4).map(_ => LogCatalog.open(s))
      val errors   = ConcurrentLinkedQueue[Throwable]()
      val threads  = catalogs
        .zipWithIndex
        .map { (c, w) =>
          Thread(() =>
            try
              for i <- 1 to 10 do
                c.commit(Seq(AddFiles(t, 1, Seq(file(s"data/t/w${w}-${i}.parquet", i))))) match
                  case CommitResult.Committed(_) =>
                    ()
                  case other =>
                    throw IllegalStateException(s"commit failed: ${other}")
            catch
              case e: Throwable =>
                errors.add(e): Unit
          )
        }
      threads.foreach(_.start())
      threads.foreach(_.join())
      errors.asScala.map(_.getMessage).toList shouldBe Nil
      LogCatalog.open(s).latest.files(t).size shouldBe 40
    }
  }

  test("should open, catch up, and commit without listing, from a root and after truncation") {
    withDatabase { s =>
      val c = LogCatalog.create(s)
      val t = newTable(c)
      for i <- 1 to 20 do
        c.commit(Seq(AddFiles(t, 1, Seq(file(s"data/t/f${i}.parquet", i)))))
      c.compact()
      for i <- 21 to 25 do
        c.commit(Seq(AddFiles(t, 1, Seq(file(s"data/t/f${i}.parquet", i)))))

      s.listings.set(0)
      val opened = LogCatalog.open(s)
      opened.latest.files(t).size shouldBe 25
      c.commit(Seq(AddFiles(t, 1, Seq(file("data/t/g.parquet", 0)))))
      opened.commit(Seq(AddFiles(t, 1, Seq(file("data/t/h.parquet", 0)))))
      opened.latest.files(t).size shouldBe 27
      s.listings.get() shouldBe 0

      c.expire(Some(RetentionPolicy(0, 1)), later).logBatches > 0 shouldBe true
      s.listings.set(0)
      LogCatalog.open(s).latest.files(t).size shouldBe 27
      s.listings.get() shouldBe 0
    }
  }

  test("should expire the files no retained version reads, and remove orphans") {
    withDatabase { s =>
      val c = LogCatalog.create(s)
      val t = newTable(c)
      for i <- 1 to 5 do
        val p = s"data/t/f${i}.parquet"
        s.put(p, Array[Byte](1))
        c.commit(Seq(RetireAll(t), AddFiles(t, 1, Seq(file(p, i)))))
      s.put("data/t/orphan.parquet", Array[Byte](1))

      val e = c.expire(Some(RetentionPolicy(0, 1)), later)
      e.files shouldBe 4
      // The orphan, and retention record 1, put at creation
      e.orphans.files shouldBe 2
      (1 to 4).flatMap(i => s.info(s"data/t/f${i}.parquet")) shouldBe Nil
      s.info("data/t/orphan.parquet") shouldBe None
      s.info("data/t/f5.parquet").isDefined shouldBe true
      c.removeOrphans(later).files shouldBe 0
      LogCatalog.open(s).latest.files(t).map(_._2.file.path) shouldBe Seq("data/t/f5.parquet")
      // A new process finds the latest retention record by `retention/latest`
      s.listings.set(0)
      LogCatalog.open(s).retention.policy shouldBe RetentionPolicy(0, 1)
      s.listings.get() shouldBe 0
    }
  }

  test("should index racing Iceberg exports and refresh them to the latest version, unlisted") {
    withDatabase { s =>
      val schema                   = Schema(IndexedSeq(Field("a", PType.Int64)))
      def rows(v: Long)            = Seq(Batch(Array(Vec.fromValues(PType.Int64, Seq(v))), 1))
      def warehouse(c: LogCatalog) = new LogWarehouse(s.uri, c)
      val w                        = warehouse(LogCatalog.create(s))
      w.replace("t", schema, rows(0))
      w.refresh()
      w.exportIceberg("t")
      val ws    = (0 until 3).map(_ => warehouse(LogCatalog.open(s)))
      val table = w.catalog.latest.tableId("t").get.toString
      LogCatalog.parallelCalls(ws.size)(i =>
        IcebergExport.write(
          ws(i).catalog,
          s.uri,
          w.catalog.latest.tableId("t").get,
          into = Some(s"t${i}")
        )
      )
      IcebergExport.ofTable(s, "", table).map(_.name).sorted shouldBe Seq("t", "t0", "t1", "t2")

      s.listings.set(0)
      LogCatalog.parallelCalls(ws.size) { i =>
        ws(i).append("t", schema, rows(i + 1L))
        ws(i).refresh()
        ws(i).refreshIcebergExport("t")
      }
      s.listings.get() shouldBe 0
      val head = w.catalog.head
      IcebergExport.ofTable(s, "", table).map(_.version).distinct shouldBe Seq(head)
    }
  }

end S3CompatibleStoreTest
