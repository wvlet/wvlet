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
package wvlet.lang.oltp

import wvlet.uni.test.UniTest

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class ScanOpenerTest extends UniTest:
  /** A run of one row whose first block takes `read` */
  private class SlowRun(key: String, read: () => Unit) extends VersionedSource:
    private val row                                               = Versioned(Bytes(key), 1, None)
    override def readsToScan(from: Bytes, until: Option[Bytes])   = true
    override def get(key: Bytes, v: Long)                         = None
    override def scan(from: Bytes, until: Option[Bytes], v: Long) =
      read()
      Iterator(row)

    override def entries = Iterator(row)

  private def open(runs: Seq[VersionedSource]): Seq[String] = ScanOpener
    .open(runs, Bytes.empty, None, 1)
    .map(_.next().key.utf8)

  test("should read the first blocks of all runs at the same time") {
    val arrived = CountDownLatch(4)
    val runs    = (0 until 4).map { i =>
      SlowRun(
        s"k${i}",
        () =>
          arrived.countDown()
          if !arrived.await(20, TimeUnit.SECONDS) then
            throw IllegalStateException("The other reads did not start")
      )
    }
    open(runs) shouldBe Seq("k0", "k1", "k2", "k3")
  }

  test("should read more runs than it has threads") {
    val runs = (0 until 200).map(i => SlowRun(s"k${i}", () => Thread.sleep(1)))
    open(runs) shouldBe (0 until 200).map(i => s"k${i}")
  }

  test("should end every read before it reports a failed one") {
    val failed = CountDownLatch(1)
    @volatile
    var ended = false
    val slow  = SlowRun(
      "slow",
      () =>
        failed.await()
        Thread.sleep(50)
        ended = true
    )
    def failing = SlowRun(
      "bad",
      () =>
        failed.countDown()
        throw java.io.IOException("injected read failure")
    )
    // The failure on the caller's thread, then on another one
    Seq(Seq(slow, failing), Seq(failing, slow)).foreach { runs =>
      ended = false
      intercept[java.io.IOException](open(runs)).getMessage shouldBe "injected read failure"
      ended shouldBe true
    }
  }

  test("should end every read when the caller is interrupted, and keep the interrupt") {
    val caller = Thread.currentThread()
    @volatile
    var ended = false
    val runs  = Seq(
      SlowRun(
        "a",
        () =>
          caller.interrupt()
          Thread.sleep(50)
          ended = true
      ),
      SlowRun("b", () => ())
    )
    val keys = open(runs)
    (Thread.interrupted(), ended, keys) shouldBe (true, true, Seq("a", "b"))
  }

  test("should scan runs in files the same whether their blocks are in memory or not") {
    val dir         = OltpTestDirs.newDir("cold-scan")
    val rows        = 2000
    def key(i: Int) = Bytes(f"k${i}%06d")
    var newest      = Map.empty[Int, Long]
    val lsm         = LsmStore.open(dir)
    (1 to 5).foreach { v =>
      val keys = (0 until rows).filter(i => v == 1 || i % 7 == v)
      newest ++= keys.map(_ -> v.toLong)
      lsm.addRun(keys.iterator.map(i => Versioned(key(i), v, Some(Bytes(s"${v}")))), v)
    }
    lsm.close()
    // A buffer that holds no block, one that holds a few, and one that holds all
    Seq(1L, 20000L, 10L << 20).foreach { bufferBytes =>
      val store = LsmStore.open(dir, BlockCache(bufferBytes))
      try
        def isCold(from: Int) = store.current.runs.map(_.readsToScan(key(from), None))
        isCold(777) shouldBe Seq.fill(5)(true)
        for
          _    <- 1 to 2
          from <- Seq(0, 1, 777, 1990, rows)
        do
          val expected = (from until (from + 50).min(rows)).map(i => key(i) -> s"${newest(i)}")
          val scan     = store.scan(key(from), None, 5)
          scan.take(50).map((k, x) => k -> x.utf8).toSeq shouldBe expected
          scan.close()
        if bufferBytes > (1L << 20) then
          isCold(777) shouldBe Seq.fill(5)(false)
        // No run has a row there
        store.current.runs.exists(_.readsToScan(Bytes("z"), None)) shouldBe false
        store.current.runs.exists(_.readsToScan(Bytes("a"), Some(Bytes("b")))) shouldBe false
      finally
        store.close()
    }
  }

end ScanOpenerTest
