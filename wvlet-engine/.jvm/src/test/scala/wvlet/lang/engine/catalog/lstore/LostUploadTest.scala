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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.exec.CancelledQuery
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.test.UniTest

import java.io.IOException

/** Writes to an L-Store database whose object store loses the connections of uploads */
class LostUploadTest extends UniTest:
  private val Bucket = "s3://lost-uploads"
  private val Root   = s"${Bucket}/db"

  private val longs           = Schema(IndexedSeq(Field("id", PType.Int64)))
  private def rows(xs: Long*) = Seq(Batch(Array(Vec.fromValues(PType.Int64, xs)), xs.size))

  // Loses the next `n` puts of keys that `what` picks, before or after the store has the object
  private class Losing extends MemoryObjectStore:
    private var left                    = 0
    private var landed                  = false
    private var what: String => Boolean = _ => false
    var puts                            = Vector.empty[(String, String)]
    var onLoss: () => Unit              = () => ()

    def lose(n: Int, landed: Boolean)(what: String => Boolean): Unit =
      left = n
      this.landed = landed
      this.what = what
      puts = Vector.empty

    def sent(request: String): Int = puts.count((r, k) => r == request && what(k))

    private def fail(r: String, uri: ObjectUri, after: Boolean): Unit =
      if r.startsWith("put") && what(uri.key) && landed == after && left > 0 then
        left -= 1
        onLoss()
        throw IOException("Broken pipe")

    beforeRequest =
      (r, uri) =>
        if r.startsWith("put") then
          puts :+= (r, uri.key)
        fail(r, uri, after = false)

    afterWrite = (r, uri) => fail(r, uri, after = true)

  end Losing

  private def withStore[A](body: (Losing, LogStorage) => A): A =
    val s = Losing()
    LogDatabases.setStore(Bucket, s)
    body(s, LogDatabases.storage(Root))

  private def ids(): Seq[Long] =
    new LogWarehouse(Root, LogWarehouse.open(Root))
      .table("t")
      .scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(b.column(0).get(_).toString.toLong))
      .toSeq
      .sorted

  for
    landed         <- Seq(false, true)
    (name, folder) <- Seq("data file" -> "db/data/", "partition set" -> "db/partition_sets/")
  do
    val when =
      if landed then
        "after the store had it"
      else
        "before the store had it"
    test(s"should append once when the connection of a ${name} is lost ${when}") {
      withStore { (s, _) =>
        // Every write lists its files in a partition set
        val w = new LogWarehouse(Root, LogWarehouse.openOrCreate(Root), maxInlineFileBytes = 1)
        w.create("t", longs, Map.empty, replace = false)
        w.append("t", longs, rows(1, 2))
        s.lose(1, landed)(_.startsWith(folder))
        w.append("t", longs, rows(3))
        s.sent("put") shouldBe 2
        ids() shouldBe Seq(1L, 2L, 3L)
      }
    }

  test("should send a new file again up to 4 times in all, with the same bytes") {
    withStore { (s, storage) =>
      s.lose(3, landed = false)(_ => true)
      storage.putNew("data/1/a", Array[Byte](1, 2))
      s.sent("put") shouldBe 4
      storage.read("data/1/a").map(_.toSeq) shouldBe Some(Seq[Byte](1, 2))

      s.lose(100, landed = true)(_ => true)
      var written = 0
      intercept[IOException] {
        storage.putNewStream("data/1/b") { out =>
          written += 1
          out.write(3)
        }
      }.getMessage shouldContain "Broken pipe"
      s.sent("put") shouldBe 4
      written shouldBe 1
    }
  }

  test("should send any other put once") {
    withStore { (s, storage) =>
      for landed <- Seq(false, true) do
        s.lose(1, landed)(_ => true)
        intercept[IOException](storage.put("roots/latest", Array[Byte](1)))
        s.sent("put") shouldBe 1
        s.lose(1, landed)(_ => true)
        intercept[IOException](storage.putStream("indexes/x")(_.write(1)))
        s.sent("put") shouldBe 1
        s.lose(1, landed)(_ => true)
        intercept[IOException](storage.putIfAbsent(s"log/${landed}", Array[Byte](1)))
        s.sent("putIfAbsent") shouldBe 1
    }
  }

  test("should not send a new file again once its query is cancelled") {
    withStore { (s, storage) =>
      s.lose(100, landed = false)(_ => true)
      val e = intercept[WvletLangException] {
        CancelledQuery.run { token =>
          s.onLoss = () => token.cancel()
          storage.putNew("data/1/a", Array[Byte](1))
        }
      }
      e.statusCode shouldBe StatusCode.QUERY_CANCELLED
      s.sent("put") shouldBe 1
    }
  }

end LostUploadTest
