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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.exec.ScanOp
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.test.UniTest

import scala.util.Random

/**
  * Consumers read every page of their buckets exactly once and in seq order, across memory, the
  * spool, and the object store, through retries, duplicates, gaps, and attempt switches
  */
class ExchangeSourceTest extends UniTest:
  private val schema = Schema(IndexedSeq(Field("k", PType.Int64), Field("v", PType.Str)))
  private val part   = ExchangePartitioning.Hash(IndexedSeq(0), 4)
  private val root   = ObjectUri("bucket", "x")

  private def batch(keys: Seq[Long]): Batch = Batch(
    Array(LongVec(PType.Int64, keys.toArray, null), StrVec(keys.map(k => s"v${k}").toArray, null)),
    keys.size
  )

  private def keysOf(batches: Iterator[Batch]): Seq[Long] =
    batches.flatMap(b => (0 until b.size).map(i => b.column(0).get(i).asInstanceOf[Long])).toSeq

  /** Run producer `task` over keys 0 until n into a buffer */
  private def produce(
      task: ProducerTask,
      n: Long,
      durability: ExchangeDurability = ExchangeDurability.None,
      spool: ExchangeSpool = null,
      limit: Long = Long.MaxValue,
      readers: Set[String] = null
  ): ExchangeBuffer =
    val buf = ExchangeBuffer(task, 4, durability, spool, limit, 0L)
    if readers != null then
      (0 until 4).foreach(buf.setReaders(_, readers))
    val sink = ExchangeSink(schema, part, buf, pageRows = 7)
    (0L until n).grouped(25).foreach(keys => sink.add(batch(keys)))
    sink.finish()
    buf

  /** The keys of `bucket` in page order, as the producer wrote them */
  private def expected(buf: ExchangeBuffer, bucket: Int): Seq[Long] =
    buf.fetch("reference", bucket, 0L, Long.MaxValue) match
      case FetchResult.Pages(pages, _, _) =>
        keysOf(pages.iterator.map(_.batch(schema)))
      case other =>
        fail(s"Expected pages, got ${other}")

  private val noIdle: () => Unit = () => ()

  private def producersOf(f: ProducerTask => PageFetcher): ExchangeProducers = t => f(t)

  test("should read the buckets of every producer task, in task, bucket, and seq order") {
    val tasks   = IndexedSeq(ProducerTask("q", 1, 0), ProducerTask("q", 1, 1))
    val buffers = tasks.map(t => t -> produce(t, 200, readers = Set("c"))).toMap
    val want    = tasks.flatMap(t => Seq(1, 3).flatMap(b => expected(buffers(t), b)))
    val source  = ExchangeSource(
      "x",
      schema,
      tasks,
      IndexedSeq(1, 3),
      producersOf(t => PageFetcher.of(buffers(t), "c")),
      maxBytes = 1,
      idle = noIdle
    )
    keysOf(source.scan(ScanSpec())) shouldBe want
    // The final acks released what the consumer read
    buffers.values.foreach(b => Seq(1, 3).foreach(p => b.memorySeqs(p) shouldBe Seq()))
  }

  test("should split a parallel scan by producer task and acknowledge parts never read") {
    val tasks   = IndexedSeq.tabulate(3)(ProducerTask("q", 1, _))
    val buffers = tasks.map(t => t -> produce(t, 200, readers = Set("c"))).toMap
    val streams = ExchangeReader.streams(tasks, IndexedSeq(1, 3))
    val want    = tasks.take(2).flatMap(t => Seq(1, 3).flatMap(b => expected(buffers(t), b)))
    def source(parallel: Boolean) =
      new ExchangeSource(
        "x",
        schema,
        streams,
        producersOf(t => PageFetcher.of(buffers(t), "c")),
        1L,
        noIdle,
        parallel = parallel
      )
    source(false).canSplit shouldBe false
    source(false).scanSplits(ScanSpec()) shouldBe None
    val s      = source(true)
    val splits = s.scanSplits(ScanSpec()).get
    splits.parts.size shouldBe 3
    // Parts in part order read what a serial scan reads; the last part is never started
    val read = splits.parts.take(2).flatMap(p => keysOf(p()))
    read shouldBe want
    splits.close()
    // Every producer task got its final acknowledgement, the unread one too
    buffers.values.foreach(b => Seq(1, 3).foreach(p => b.memorySeqs(p) shouldBe Seq()))
  }

  test("should release the pages of its producer when a scan ends early") {
    // A merged read fetches more at once
    Seq(-1 -> 200, 0 -> 200_000).foreach { (mergeKey, n) =>
      val task   = ProducerTask("q", 1, 0)
      val buf    = produce(task, n, readers = Set("c"))
      val source =
        new ExchangeSource(
          "x",
          schema,
          ExchangeReader.streams(IndexedSeq(task), IndexedSeq(1, 3)),
          producersOf(_ => PageFetcher.of(buf, "c")),
          1L,
          noIdle,
          mergeKey = mergeKey
        )
      val scan = ScanOp(source, Schema(IndexedSeq(schema(0))), Some(IndexedSeq(0)), None)
      (scan.next() == null) shouldBe false
      buf.memorySeqs(3).nonEmpty shouldBe true
      scan.close()
      Seq(1, 3).foreach(b => buf.memorySeqs(b) shouldBe Seq())
    }
  }

  test("should not wait for producers that haven't started when a scan ends early") {
    val tasks  = IndexedSeq(ProducerTask("q", 1, 0), ProducerTask("q", 1, 1))
    val buf    = produce(tasks(0), 200, readers = Set("c"))
    val source = ExchangeSource(
      "x",
      schema,
      tasks,
      IndexedSeq(1),
      producersOf(t =>
        if t == tasks(0) then
          PageFetcher.of(buf, "c")
        else
          fail(s"Looked for ${t}")
      ),
      maxBytes = 1,
      idle = noIdle
    )
    val scan = ScanOp(source, schema, None, None)
    (scan.next() == null) shouldBe false
    scan.close()
    buf.memorySeqs(1) shouldBe Seq()
  }

  test("should scan only the requested columns") {
    val task   = ProducerTask("q", 1, 0)
    val buf    = produce(task, 20)
    val source = ExchangeSource(
      "x",
      schema,
      IndexedSeq(task),
      IndexedSeq(0),
      _ => PageFetcher.of(buf, "c"),
      idle = noIdle
    )
    val rows =
      source
        .scan(ScanSpec(columns = Some(Seq("v"))))
        .flatMap(b => (0 until b.size).map(i => b.row(i).toSeq))
        .toSeq
    rows shouldBe expected(buf, 0).map(k => Seq(s"v${k}"))
  }

  test("should continue in seq order from the object store after the producer is lost") {
    val store   = MemoryObjectStore()
    val markers = ObjectStoreCommitMarkers(store, root)
    val task    = ProducerTask("q", 2, 0)
    val spool   =
      new ObjectStoreSpool(store, ObjectStoreSpool(store, root, task, 0).prefix, segmentBytes = 300)
    // A tiny memory limit: most pages leave memory and live only in segments
    val live = produce(
      task,
      300,
      ExchangeDurability.Durable,
      spool,
      limit = 400L,
      readers = Set("c")
    )
    live.commit(0, markers)
    val want = (0 until 4).map(expected(live, _))
    (0 until 4).foreach { b =>
      var lost   = false
      val reader = ExchangeReader(
        schema,
        IndexedSeq(task),
        IndexedSeq(b),
        producersOf(t =>
          if lost then
            PageFetcher.of(CommittedOutput.open(store, root, t, markers).get)
          else
            // The live attempt answers twice, then is lost
            new PageFetcher:
              private var calls                                                = 0
              def fetch(bucket: Int, token: Long, maxBytes: Long): FetchResult =
                calls += 1
                if calls > 2 then
                  lost = true
                  FetchResult.UnknownAttempt
                else
                  live.fetch("c", bucket, token, 1L)
        ),
        idle = noIdle
      )
      keysOf(reader.batches) shouldBe want(b)
    }
  }

  test("should accept each page once in order through duplicates, gaps, and attempt switches") {
    val task     = ProducerTask("q", 3, 0)
    val attempts = IndexedSeq(produce(task, 500), produce(task, 500))
    val rand     = Random(42)
    // Answers from a random attempt and a random token near the asked one, sometimes losing pages
    val flaky: PageFetcher =
      (bucket, token, maxBytes) =>
        val a    = attempts(rand.nextInt(2))
        val from = math.max(0L, token - rand.nextInt(3))
        a.fetch("c", bucket, from, rand.nextInt(400).toLong) match
          case FetchResult.Pages(pages, next, finished) if pages.nonEmpty && rand.nextInt(4) == 0 =>
            // A lost page in the middle of an answer
            val drop = rand.nextInt(pages.size)
            FetchResult.Pages(pages.patch(drop, Nil, 1), next, finished)
          case other =>
            other
    (0 until 4).foreach { b =>
      val reader = ExchangeReader(
        schema,
        IndexedSeq(task),
        IndexedSeq(b),
        _ => flaky,
        idle = noIdle
      )
      keysOf(reader.batches) shouldBe expected(attempts(0), b)
    }
  }

  test("should count duplicates and gaps it skipped") {
    val task                 = ProducerTask("q", 4, 0)
    val buf                  = produce(task, 100)
    var call                 = 0
    val fetcher: PageFetcher =
      (bucket, token, maxBytes) =>
        call += 1
        call match
          case 1 =>
            buf.fetch("c", bucket, token, 1L)
          case 2 =>
            // From 0 again: a duplicate
            buf.fetch("c", bucket, 0L, 1L)
          case 3 =>
            // Skips the page asked for: a gap
            buf.fetch("c", bucket, token + 1, 1L)
          case _ =>
            buf.fetch("c", bucket, token, Long.MaxValue)
    val reader = ExchangeReader(
      schema,
      IndexedSeq(task),
      IndexedSeq(0),
      _ => fetcher,
      idle = noIdle
    )
    keysOf(reader.batches) shouldBe expected(buf, 0)
    reader.duplicates shouldBe 1L
    reader.gaps shouldBe 1L
  }

  test("should fail on a released page under none and on a page of another stream") {
    val task = ProducerTask("q", 5, 0)
    val buf  = produce(task, 100, readers = Set("a"))
    buf.ack("a", 0, 2L)
    val gone = intercept[WvletLangException] {
      ExchangeReader(
        schema,
        IndexedSeq(task),
        IndexedSeq(0),
        _ => PageFetcher.of(buf, "b"),
        idle = noIdle
      ).nextBatch()
    }
    gone.statusCode shouldBe StatusCode.QUERY_EXECUTION_FAILURE
    val other = intercept[WvletLangException] {
      ExchangeReader(
        schema,
        IndexedSeq(task),
        IndexedSeq(1),
        _ => (_, t, m) => buf.fetch("c", 2, t, m),
        idle = noIdle
      ).nextBatch()
    }
    other.statusCode shouldBe StatusCode.CORRUPTED_EXCHANGE_PAGE
  }

  test("should wait for a replacement attempt that is behind, keeping next") {
    val task  = ProducerTask("q", 6, 0)
    val first = produce(task, 100)
    // A retry that has produced nothing yet, then produces everything while the reader waits
    val retry  = ExchangeBuffer(task, 4, ExchangeDurability.None, null, Long.MaxValue, 0L)
    var calls  = 0
    var idles  = 0
    val reader = ExchangeReader(
      schema,
      IndexedSeq(task),
      IndexedSeq(0),
      _ =>
        calls += 1
        if calls == 1 then
          (b, t, m) =>
            if t >= 2 then
              FetchResult.UnknownAttempt
            else
              first.fetch("c", b, t, 1L)
        else
          PageFetcher.of(retry, "c")
      ,
      idle =
        () =>
          idles += 1
          if idles == 3 then
            val sink = ExchangeSink(schema, part, retry, pageRows = 7)
            (0L until 100L).grouped(25).foreach(keys => sink.add(batch(keys)))
            sink.finish()
    )
    keysOf(reader.batches) shouldBe expected(first, 0)
    idles shouldBe 3
  }

  test("should send the final acks when a reader stops early") {
    val tasks   = IndexedSeq(ProducerTask("q", 7, 0), ProducerTask("q", 7, 1))
    val buffers = tasks.map(t => t -> produce(t, 100, readers = Set("c"))).toMap
    val reader  = ExchangeReader(
      schema,
      tasks,
      IndexedSeq(0, 1),
      t => PageFetcher.of(buffers(t), "c"),
      idle = noIdle
    )
    reader.nextBatch().isDefined shouldBe true
    reader.close()
    reader.nextBatch() shouldBe None
    buffers.values.foreach(_.memoryBytes shouldBe 0L)
  }

  // Counts the calls of `f`
  private class Counting(f: PageFetcher) extends PageFetcher:
    var fetches = 0
    var starts  = 0

    def fetch(bucket: Int, token: Long, maxBytes: Long): FetchResult =
      fetches += 1
      f.fetch(bucket, token, maxBytes)

    override def fetchStarts(buckets: IndexedSeq[Int], maxBytes: Long): IndexedSeq[FetchResult] =
      starts += 1
      f.fetchStarts(buckets, maxBytes)

    override def done(): Unit = f.done()

  test("should read a finished producer's small buckets in one call per producer task") {
    val tasks    = IndexedSeq(ProducerTask("q", 8, 0), ProducerTask("q", 8, 1))
    val buffers  = tasks.map(t => t -> produce(t, 200, readers = Set("c"))).toMap
    val fetchers = tasks.map(t => t -> Counting(PageFetcher.of(buffers(t), "c"))).toMap
    val want     = tasks.flatMap(t => (0 until 4).flatMap(b => expected(buffers(t), b)))
    val reader   = ExchangeReader(schema, tasks, IndexedSeq(0, 1, 2, 3), fetchers(_), idle = noIdle)
    keysOf(reader.batches) shouldBe want
    fetchers
      .values
      .foreach { f =>
        f.starts shouldBe 1
        f.fetches shouldBe 0
      }
    buffers.values.foreach(_.memoryBytes shouldBe 0L)
  }

  test("should fetch the rest of a stream after its first pages") {
    val task    = ProducerTask("q", 9, 0)
    val buf     = ExchangeBuffer(task, 4, ExchangeDurability.None, null, Long.MaxValue, 0L)
    val sink    = ExchangeSink(schema, part, buf, pageRows = 7)
    val fetcher = Counting(PageFetcher.of(buf, "c"))
    // The producer runs on: buckets have pages, and more come after the first answers
    sink.add(batch(0L until 100L))
    var idles  = 0
    val reader = ExchangeReader(
      schema,
      IndexedSeq(task),
      IndexedSeq(0, 1, 2, 3),
      _ => fetcher,
      idle =
        () =>
          idles += 1
          if idles == 1 then
            sink.add(batch(100L until 200L))
            sink.finish()
    )
    val keys = keysOf(reader.batches)
    keys.sorted shouldBe (0L until 200L)
    (0 until 4).flatMap(expected(buf, _)) shouldBe keys
    fetcher.starts shouldBe 1
  }

end ExchangeSourceTest
