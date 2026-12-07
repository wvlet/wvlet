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

import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import java.io.File
import java.nio.file.Files

/** A spool in a local folder: one data file per attempt, plus its index */
class LocalExchangeSpoolTest extends UniTest:
  private val schema = Schema(IndexedSeq(Field("k", PType.Int64)))
  private val task   = ProducerTask("q-local", 1, 0)

  private def batch(keys: Seq[Long]): Batch = Batch(
    Array(LongVec(PType.Int64, keys.toArray, null)),
    keys.size
  )

  private def withRoot[A](f: File => A): A =
    val root = Files.createTempDirectory("wvlet-exchange").toFile
    try
      f(root)
    finally
      def rm(f: File): Unit =
        Option(f.listFiles()).foreach(_.foreach(rm))
        f.delete()
      rm(root)

  test("should spool a local attempt to one data file and replay it from its index") {
    withRoot { root =>
      val spool = LocalExchangeSpool(root.getPath, task, 2)
      spool.dir shouldBe File(root, "q-local/1/0/2")
      val buf = ExchangeBuffer(task, 4, ExchangeDurability.Local, spool, Long.MaxValue, 0L)
      buf.setReaders(0, Set("c"))
      val sink = ExchangeSink(
        schema,
        ExchangePartitioning.Hash(IndexedSeq(0), 4),
        buf,
        pageRows = 5
      )
      (0 until 10).foreach(i => sink.add(batch((i * 10L) until (i * 10L + 10))))
      sink.finish()
      buf.commit(2, MemoryCommitMarkers()) shouldBe CommitRecord.Committed(2)
      spool.dir.list().toSeq.sorted shouldBe Seq("data", "index")
      val index = LocalExchangeSpool.readIndex(spool.dir).get
      index.attempt shouldBe 2
      index.stats.map(_.pages) shouldBe (0 until 4).map(buf.pages(_))
      // Acked pages left memory but stay readable from the data file
      pagesOf(buf.fetch("c", 0, buf.pages(0), Long.MaxValue))
      buf.memorySeqs(0) shouldBe Seq()
      val out  = CommittedOutput(index, spool)
      val rows = (0 until 4).flatMap { b =>
        val r = out.fetch(b, 0L, Long.MaxValue)
        r.pages.map(_.key.seq) shouldBe (0L until buf.pages(b))
        r.pages
          .flatMap { p =>
            val x = p.batch(schema)
            (0 until x.size).map(i => x.column(0).get(i).asInstanceOf[Long])
          }
      }
      rows.sorted shouldBe (0L until 100L)
      spool.delete()
      spool.dir.exists() shouldBe false
    }
  }

  private def pagesOf(r: FetchResult): FetchResult.Pages =
    r match
      case p: FetchResult.Pages =>
        p
      case other =>
        fail(s"Expected pages, got ${other}")

end LocalExchangeSpoolTest
