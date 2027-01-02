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

import wvlet.lang.engine.exec.GroupTable
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import scala.collection.mutable.ArrayBuffer

/** A spool in memory, for tests of the tiers above it */
class MemorySpool extends ExchangeSpool:
  val pages             = ArrayBuffer.empty[Array[Byte]]
  var flushes           = 0
  var deleted           = false
  def bytesWritten      = pages.iterator.map(_.length.toLong).sum
  def flush(): Unit     = flushes += 1
  def delete(): Unit    = deleted = true
  var index: SpoolIndex = null
  // Called before a write returns
  var onWrite: () => Unit                      = () => ()
  def writeIndex(i: SpoolIndex): Unit          = index = i
  def write(page: ExchangePage): SpoolLocation =
    val loc = synchronized {
      pages += page.bytes.clone()
      SpoolLocation(0, pages.size - 1, page.size)
    }
    onWrite()
    loc

  def read(loc: SpoolLocation): ExchangePage = ExchangePage.read(
    synchronized(pages(loc.offset.toInt))
  )

/** Routing rows to buckets, cutting pages, and serving them across memory and the spool */
class ExchangeBufferTest extends UniTest:
  private val schema = Schema(IndexedSeq(Field("k", PType.Int64), Field("v", PType.Str)))
  private val task   = ProducerTask("q1", 1, 3)

  private def batch(keys: Seq[Long]): Batch = Batch(
    Array(LongVec(PType.Int64, keys.toArray, null), StrVec(keys.map(k => s"v${k}").toArray, null)),
    keys.size
  )

  private def keysOf(pages: Seq[ExchangePage]): Seq[Long] = pages.flatMap { p =>
    val b = p.batch(schema)
    (0 until b.size).map(i => b.column(0).get(i).asInstanceOf[Long])
  }

  private def buffer(
      buckets: Int = 1,
      durability: ExchangeDurability = ExchangeDurability.None,
      spool: ExchangeSpool = null,
      limit: Long = Long.MaxValue,
      spillAfter: Long = 0L,
      clock: () => Long = () => 0L
  ): ExchangeBuffer = ExchangeBuffer(
    task,
    buckets,
    durability,
    spool,
    limit,
    spillAfter,
    clock = clock
  )

  private def pagesOf(r: FetchResult): FetchResult.Pages =
    r match
      case p: FetchResult.Pages =>
        p
      case other =>
        fail(s"Expected pages, got ${other}")

  test("should route equal keys to one bucket, every row once, the same in every task") {
    val part   = ExchangePartitioning.Hash(IndexedSeq(0), 16)
    val b      = batch((0L until 5000L).map(_ % 1000))
    val routed = part.router(schema).route(b)
    routed.toSeq.map(_.toSeq) shouldBe part.router(schema).route(b).toSeq.map(_.toSeq)
    routed.flatten.sorted.toSeq shouldBe (0 until 5000)
    val bucketOfKey = routed.zipWithIndex.flatMap((rows, p) => rows.map(r => (r % 1000) -> p)).toMap
    routed
      .zipWithIndex
      .foreach { (rows, p) =>
        rows.foreach(r => bucketOfKey(r % 1000) shouldBe p)
      }
    routed.count(_.length > 0) shouldBe 16
    // A consumer's own hash partitions, from the plain hash's top bits, still spread a bucket
    val one  = b.gather(routed(0), routed(0).length)
    val h    = GroupTable(IndexedSeq(PType.Int64)).keyHashes(Array(one.column(0)), one.size)
    val subs = GroupTable.partitionRows(h, one.size, 16)
    subs.count(_.length > 0) shouldBe 16
  }

  test("should send every row to the one bucket of a broadcast or gather") {
    Seq(ExchangePartitioning.Broadcast, ExchangePartitioning.Gather).foreach { part =>
      part.buckets shouldBe 1
      part.router(schema).route(batch(Seq(5L, 6L, 7L))).toSeq.map(_.toSeq) shouldBe
        Seq(Seq(0, 1, 2))
    }
  }

  test("should cut pages by row count and number them from 0 per bucket") {
    val part                  = ExchangePartitioning.Hash(IndexedSeq(0), 2)
    def run(): ExchangeBuffer =
      val buf  = buffer(buckets = 2)
      val sink = ExchangeSink(schema, part, buf, pageRows = 100)
      (0 until 10).foreach(i => sink.add(batch((i * 50L until (i + 1) * 50L))))
      sink.finish()
      buf
    val buf = run()
    (0 until 2).foreach { p =>
      val r = pagesOf(buf.fetch("c", p, 0L, Long.MaxValue))
      r.finished shouldBe true
      r.next shouldBe buf.pages(p)
      r.pages.map(_.key.seq) shouldBe (0L until buf.pages(p))
      r.pages.map(_.key.bucket).distinct shouldBe Seq(p)
      r.pages.dropRight(1).map(_.rows).distinct shouldBe Seq(100)
    }
    val all = (0 until 2).flatMap(p => keysOf(pagesOf(buf.fetch("c", p, 0L, Long.MaxValue)).pages))
    all.sorted shouldBe (0L until 500L)
    // Another attempt over the same rows in other batch sizes makes the same pages
    val again = buffer(buckets = 2)
    val sink  = ExchangeSink(schema, part, again, pageRows = 100)
    (0L until 500L).grouped(37).foreach(keys => sink.add(batch(keys)))
    sink.finish()
    (0 until 2).foreach { p =>
      val a = pagesOf(buf.fetch("c", p, 0L, Long.MaxValue)).pages.map(_.bytes.toSeq)
      a shouldBe pagesOf(again.fetch("c", p, 0L, Long.MaxValue)).pages.map(_.bytes.toSeq)
    }
  }

  test("should copy deferred columns, NULLs, and vectors of mixed classes into pages") {
    val dec    = PType.Decimal(10, 2)
    val wide   = Schema(IndexedSeq(Field("k", PType.Int64), Field("v", PType.Str), Field("d", dec)))
    val part   = ExchangePartitioning.Hash(IndexedSeq(0), 2)
    val expect = ArrayBuffer.empty[Seq[Any]]
    def input(from: Int, n: Int, boxed: Boolean): Batch =
      val keys  = Array.tabulate(n)(i => (from + i).toLong)
      val nulls = Array.tabulate(n)(i => (from + i) % 7 == 0)
      val strs  =
        Array.tabulate(n)(i =>
          if nulls(i) then
            null
          else
            s"s${from + i}"
        )
      val d: Vec =
        if boxed then
          ObjVec(
            dec,
            Array.tabulate[AnyRef](n)(i =>
              if nulls(i) then
                null
              else
                java.math.BigDecimal.valueOf(from + i, 2)
            ),
            nulls
          )
        else
          LongVec(dec, keys, nulls)
      Batch(Array(LongVec(PType.Int64, keys, null), StrVec(strs, nulls), d), n)
    val buf  = buffer(buckets = 2)
    val sink = ExchangeSink(wide, part, buf, pageRows = 64)
    (0 until 12).foreach { i =>
      val b = input(i * 30, 30, boxed = i % 3 == 2)
      // Every other batch arrives with deferred columns, reversed
      val in =
        if i % 2 == 0 then
          b
        else
          b.take(Array.tabulate(30)(29 - _), 30)
      (0 until in.size).foreach(r => expect += in.row(r).toSeq)
      sink.add(in)
    }
    sink.finish()
    val got = (0 until 2).flatMap { p =>
      pagesOf(buf.fetch("c", p, 0L, Long.MaxValue))
        .pages
        .flatMap { pg =>
          val b = pg.batch(wide)
          (0 until b.size).map(r => b.row(r).toSeq)
        }
    }
    def norm(rows: Seq[Seq[Any]]): Seq[String] =
      rows.map(_.map(String.valueOf).mkString(",")).sorted
    norm(got) shouldBe norm(expect.toSeq)
  }

  test("should write the same pages scattering columns across buckets as gathering per bucket") {
    val dec  = PType.Decimal(10, 2)
    val wide = Schema(
      IndexedSeq(
        Field("k", PType.Int64),
        Field("i", PType.Int32),
        Field("x", PType.Float64),
        Field("b", PType.Bool),
        Field("s", PType.Str),
        Field("d", dec)
      )
    )
    val part                            = ExchangePartitioning.Hash(IndexedSeq(0), 8)
    def input(from: Int, n: Int): Batch =
      val keys   = Array.tabulate(n)(i => (from + i).toLong)
      val nulls  = Array.tabulate(n)(i => (from + i) % 7 == 0)
      val d: Vec =
        if from % 3 == 2 then
          ObjVec(
            dec,
            Array.tabulate[AnyRef](n)(i =>
              if nulls(i) then
                null
              else
                java.math.BigDecimal.valueOf(from + i, 2)
            ),
            nulls
          )
        else
          LongVec(dec, keys, nulls)
      Batch(
        Array(
          LongVec(PType.Int64, keys, null),
          IntVec(PType.Int32, Array.tabulate(n)(i => from + i), nulls),
          DoubleVec(Array.tabulate(n)(i => (from + i) * 0.5), nulls),
          BoolVec(Array.tabulate(n)(i => (from + i) % 2 == 0), null),
          StrVec(
            Array.tabulate(n)(i =>
              if nulls(i) then
                null
              else
                s"s${(from + i) % 5}"
            ),
            nulls
          ),
          d
        ),
        n
      )
    end input
    // Batches of `sizes` rows, every other one with deferred columns, reversed
    def pages(scatter: Boolean, pageRows: Int, sizes: Seq[Int]): Seq[Seq[Seq[Byte]]] =
      val buf  = buffer(buckets = 8)
      val sink = ExchangeSink(wide, part, buf, pageRows = pageRows, scatter = scatter)
      var from = 0
      sizes
        .zipWithIndex
        .foreach { (n, i) =>
          val b = input(from, n)
          sink.add(
            if i % 2 == 0 then
              b
            else
              b.take(Array.tabulate(n)(n - 1 - _), n)
          )
          from += n
        }
      sink.finish()
      (0 until 8).map(p => pagesOf(buf.fetch("c", p, 0L, Long.MaxValue)).pages.map(_.bytes.toSeq))
    // Small runs, then runs long enough to scatter columns that aren't deferred
    Seq(16 -> (1 to 40).map(i => (i * 13) % 97 + 1), 12000 -> Seq(70000, 100, 90000, 3)).foreach {
      (pageRows, sizes) =>
        val scattered = pages(scatter = true, pageRows, sizes)
        scattered.flatten.size > 8 shouldBe true
        scattered shouldBe pages(scatter = false, pageRows, sizes)
    }
  }

  test("should never look finished once its attempt is dropped") {
    val buf = buffer()
    buf.setReaders(0, Set("c"))
    buf.add(0, batch(Seq(1L)))
    buf.discard()
    // The task may still be writing its last pages
    buf.add(0, batch(Seq(2L)))
    buf.finish()
    buf.fetch("c", 0, 0L, Long.MaxValue) shouldBe FetchResult.UnknownAttempt
    buf.fetchStarts("c", IndexedSeq(0), Long.MaxValue) shouldBe Seq(FetchResult.UnknownAttempt)
  }

  test("should serve pages from a token up to a byte limit, and say when the producer finished") {
    val buf = buffer()
    (0 until 5).foreach(i => buf.add(0, batch(Seq(i.toLong))))
    val first = pagesOf(buf.fetch("c", 0, 0L, 1L))
    first.pages.map(_.key.seq) shouldBe Seq(0L)
    first.finished shouldBe false
    val rest = pagesOf(buf.fetch("c", 0, first.next, Long.MaxValue))
    rest.pages.map(_.key.seq) shouldBe Seq(1L, 2L, 3L, 4L)
    rest.finished shouldBe false
    buf.finish()
    val done = pagesOf(buf.fetch("c", 0, rest.next, Long.MaxValue))
    done.pages.size shouldBe 0
    done.finished shouldBe true
  }

  test(
    "should release acknowledged pages only after every reader acks, and answer gone under none"
  ) {
    val buf = buffer()
    buf.setReaders(0, Set("a", "b"))
    (0 until 4).foreach(i => buf.add(0, batch(Seq(i.toLong))))
    pagesOf(buf.fetch("a", 0, 3L, Long.MaxValue))
    buf.memorySeqs(0) shouldBe Seq(0L, 1L, 2L, 3L)
    pagesOf(buf.fetch("b", 0, 2L, Long.MaxValue))
    buf.memorySeqs(0) shouldBe Seq(2L, 3L)
    // A re-sent token at or above the release point returns the pages again
    pagesOf(buf.fetch("b", 0, 2L, Long.MaxValue)).pages.map(_.key.seq) shouldBe Seq(2L, 3L)
    buf.fetch("b", 0, 1L, Long.MaxValue) shouldBe FetchResult.Gone
    buf.finishReader("a")
    buf.finishReader("b")
    buf.memoryBytes shouldBe 0L
    // Pages added after every reader finished are released at once
    buf.add(0, batch(Seq(9L)))
    buf.memoryBytes shouldBe 0L
  }

  test("should keep a reader's final ack that came before its bucket's readers were set") {
    val buf = buffer()
    buf.add(0, batch(Seq(0L)))
    buf.finishReader("a")
    buf.setReaders(0, Set("a"))
    buf.memoryBytes shouldBe 0L
  }

  test("should keep write-behind copies after acks under local and replay them") {
    val spool = MemorySpool()
    val buf   = buffer(durability = ExchangeDurability.Local, spool = spool)
    buf.setReaders(0, Set("a"))
    (0 until 4).foreach(i => buf.add(0, batch(Seq(i.toLong))))
    buf.spooledSeqs(0) shouldBe Seq(0L, 1L, 2L, 3L)
    pagesOf(buf.fetch("a", 0, 3L, Long.MaxValue))
    buf.memorySeqs(0) shouldBe Seq(3L)
    // A replacement consumer replays from token 0, reading the spool, then memory
    keysOf(pagesOf(buf.fetch("a", 0, 0L, Long.MaxValue)).pages) shouldBe Seq(0L, 1L, 2L, 3L)
    buf.finish()
    spool.flushes shouldBe 1
  }

  test("should keep a page acknowledged during its write in memory until its copy is there") {
    val spool = MemorySpool()
    val buf   = buffer(durability = ExchangeDurability.Local, spool = spool)
    buf.setReaders(0, Set("a"))
    var during = Seq.empty[Long]
    spool.onWrite =
      () =>
        buf.fetch("a", 0, 1L, Long.MaxValue)
        during = buf.memorySeqs(0)
    buf.add(0, batch(Seq(0L)))
    during shouldBe Seq(0L)
    buf.memorySeqs(0) shouldBe Seq()
    buf.spooledSeqs(0) shouldBe Seq(0L)
  }

  test("should forget a page acknowledged while it is spilled") {
    val spool = MemorySpool()
    val buf   = buffer(spool = spool, limit = 1L)
    buf.setReaders(0, Set("a"))
    spool.onWrite = () => buf.fetch("a", 0, 1L, Long.MaxValue)
    buf.add(0, batch(Seq(0L)))
    spool.pages.size shouldBe 1
    buf.memorySeqs(0) shouldBe Seq()
    buf.spooledSeqs(0) shouldBe Seq()
  }

  test("should spill to the spool once memory stays full past the threshold, never blocking") {
    var now   = 0L
    val spool = MemorySpool()
    val buf   = buffer(spool = spool, limit = 1L, spillAfter = 100L, clock = () => now)
    buf.setReaders(0, Set("a"))
    buf.add(0, batch(Seq(0L)))
    buf.add(0, batch(Seq(1L)))
    buf.spooledSeqs(0) shouldBe Seq()
    now = 100L
    buf.add(0, batch(Seq(2L)))
    buf.memorySeqs(0) shouldBe Seq()
    buf.spooledSeqs(0) shouldBe Seq(0L, 1L, 2L)
    buf.memoryBytes shouldBe 0L
    // Memory is below the limit again: a new page waits for the threshold anew
    buf.add(0, batch(Seq(3L)))
    buf.memorySeqs(0) shouldBe Seq(3L)
    keysOf(pagesOf(buf.fetch("a", 0, 0L, Long.MaxValue)).pages) shouldBe Seq(0L, 1L, 2L, 3L)
  }

  test("should spill at once while no consumer is scheduled, and keep pages without a spool") {
    val spool = MemorySpool()
    val early = buffer(spool = spool, limit = 1L, spillAfter = 1000L)
    early.add(0, batch(Seq(0L)))
    early.spooledSeqs(0) shouldBe Seq(0L)
    val noSpool = buffer(limit = 1L)
    (0 until 3).foreach(i => noSpool.add(0, batch(Seq(i.toLong))))
    noSpool.memorySeqs(0) shouldBe Seq(0L, 1L, 2L)
  }

  test("should free all memory of a finished task") {
    val spool = MemorySpool()
    val buf   = buffer(buckets = 2, spool = spool)
    buf.setReaders(0, Set("a"))
    buf.add(0, batch(Seq(0L)))
    buf.add(1, batch(Seq(1L)))
    buf.finish()
    buf.spillAll()
    buf.memoryBytes shouldBe 0L
    keysOf(pagesOf(buf.fetch("a", 1, 0L, Long.MaxValue)).pages) shouldBe Seq(1L)
  }

  test("should answer the first pages of several buckets up to a byte budget") {
    val buf = buffer(buckets = 3)
    (0 until 3).foreach(b => buf.add(b, batch(Seq(b.toLong))))
    buf.add(0, batch(Seq(10L)))
    buf.finish()
    val all = buf.fetchStarts("c", IndexedSeq(2, 0, 1), Long.MaxValue).map(pagesOf)
    all.map(p => keysOf(p.pages)) shouldBe Seq(Seq(2L), Seq(0L, 10L), Seq(1L))
    all.map(_.finished) shouldBe Seq(true, true, true)
    // One page fills the budget: only the first bucket is answered
    val one = buf.fetchStarts("c", IndexedSeq(0, 1), 1L).map(pagesOf)
    one.map(p => keysOf(p.pages)) shouldBe Seq(Seq(0L))
    one.head.finished shouldBe false
  }

end ExchangeBufferTest
