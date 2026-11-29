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
package wvlet.lang.engine.exec

import wvlet.lang.engine.catalog.*
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

class MorselOpTest extends UniTest:
  private val runner = ThreadPoolRunner(4)

  override def afterAll: Unit = runner.shutdown()

  private val schema = Schema(IndexedSeq(Field("x", PType.Int64)))

  /** A source of `parts` parts holding 100 consecutive values each */
  private class Splittable(parts: Int, failAt: Int = -1) extends TableSource:
    val name                        = "t"
    val schema                      = MorselOpTest.this.schema
    val read                        = AtomicInteger(0)
    val closed                      = AtomicBoolean(false)
    override def canSplit           = true
    private def part(k: Int): Batch =
      if k == failAt then
        throw IllegalStateException(s"part ${k} failed")
      // Later parts finish first, so ordering can't come from completion order
      Thread.sleep((parts - k).toLong)
      read.incrementAndGet()
      Batch(Array(LongVec(PType.Int64, Array.tabulate(100)(i => (k * 100 + i).toLong), null)), 100)

    def scan(spec: ScanSpec): Iterator[Batch]                   = Iterator.range(0, parts).map(part)
    override def scanSplits(spec: ScanSpec): Option[ScanSplits] =
      if parts <= 1 then
        None
      else
        Some(
          ScanSplits(
            (0 until parts).map(k => () => Iterator.single(part(k))),
            () => closed.set(true),
            IndexedSeq.fill(parts)(100L)
          )
        )

  private def evenFilter(input: Operator): Operator = FilterOp(
    input,
    Compare(
      CmpOp.Eq,
      Arith(ArithOp.Mod, ColRef(0, PType.Int64, "x"), Const(2L, PType.Int64), PType.Int64),
      Const(0L, PType.Int64)
    )
  )

  private def values(op: Operator): Seq[Long] =
    try op.drain().flatMap(b => (0 until b.size).map(i => b.column(0).get(i).asInstanceOf[Long]))
    finally op.close()

  /**
    * A morsel over one in-memory batch of 1000 values, whose pipeline records the rows of each run
    * and the threads it runs on, with builds of `buildRows` rows
    */
  private def overOneBatch(buildRows: Long): (Seq[Long], Seq[Long], Set[String]) =
    val batch  = Batch(Array(LongVec(PType.Int64, Array.tabulate(1000)(_.toLong), null)), 1000)
    val source = BreakerSource(IteratorOp(schema, () => Iterator.single(batch), "one"), "Aggregate")
    val runs   = java.util.concurrent.ConcurrentLinkedQueue[Long]()
    val threads = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()
    val op      = MorselOp(
      Seq(
        MorselOp.Segment(
          ScanOp(source, schema, None, None),
          x =>
            x match
              case p: IteratorOp =>
                runs.add(p.rows)
              case _ =>
                runs.add(-1L)
            threads.add(Thread.currentThread().getName)
            evenFilter(x)
        )
      ),
      schema,
      runner,
      Nil,
      List(() => source.close()),
      Nil,
      Some(() => buildRows),
      Nil,
      Nil,
      Nil
    )
    import scala.jdk.CollectionConverters.*
    (values(op), runs.asScala.toSeq, threads.asScala.toSet)

  end overOneBatch

  test("should run a pipeline over one batch as row ranges when its builds are large") {
    val (out, runs, threads) = overOneBatch(MorselOp.SliceBuildRows)
    out shouldBe (0L until 1000L by 2L)
    runs.sorted shouldBe Seq.fill(4)(250L)
    threads.contains(Thread.currentThread().getName) shouldBe false
  }

  test("should run a pipeline over one batch on the calling thread when its builds are small") {
    val (out, runs, threads) = overOneBatch(MorselOp.SliceBuildRows - 1)
    out shouldBe (0L until 1000L by 2L)
    runs shouldBe Seq(-1L)
    threads shouldBe Set(Thread.currentThread().getName)
  }

  test("should emit parts in order through the pipeline") {
    val src = Splittable(20)
    val op  = MorselOp(ScanOp(src, schema, None, None), evenFilter, schema, runner)
    values(op) shouldBe (0L until 2000L by 2L)
    src.closed.get() shouldBe true
  }

  test("should give each part's pipeline the part's row count") {
    val src  = Splittable(8)
    val seen = java.util.concurrent.ConcurrentLinkedQueue[Long]()
    val op   = MorselOp(
      ScanOp(src, schema, None, None),
      x =>
        x match
          case p: IteratorOp =>
            seen.add(p.rows)
          case _ =>
        x
      ,
      schema,
      runner
    )
    values(op).size shouldBe 800
    seen.toArray.toSeq shouldBe Seq.fill(8)(100L)
  }

  test("should stop reading parts when closed early") {
    val src = Splittable(100)
    val op  = LimitOp(MorselOp(ScanOp(src, schema, None, None), identity, schema, runner), 5, 0)
    values(op) shouldBe (0L until 5L)
    src.closed.get() shouldBe true
    // At most the in-flight window was read
    (src.read.get() <= 2 * runner.parallelism + 1) shouldBe true
  }

  test("should rethrow a failing part") {
    val src = Splittable(10, failAt = 3)
    val op  = MorselOp(ScanOp(src, schema, None, None), identity, schema, runner)
    intercept[IllegalStateException] {
      values(op)
    }
    src.closed.get() shouldBe true
  }

  test("should scan sequentially when the source has a single part") {
    val src = Splittable(1)
    values(MorselOp(ScanOp(src, schema, None, None), evenFilter, schema, runner)) shouldBe
      (0L until 100L by 2L)
  }

  test("should wait, when interrupted, for the part whose result it was waiting for") {
    // One part takes long: the reader waits for it when it is interrupted. Closing must wait for
    // that part too before it releases what the parts read
    val events  = java.util.concurrent.ConcurrentLinkedQueue[String]()
    val started = java.util.concurrent.CountDownLatch(1)
    val runs    = java.util.concurrent.atomic.AtomicInteger(0)
    val op      = MorselOp(
      ScanOp(Splittable(3), schema, None, None),
      x =>
        if runs.getAndIncrement() == 0 then
          started.countDown()
          Thread.sleep(700)
          events.add("part ended")
        x
      ,
      schema,
      runner,
      Nil,
      List(() =>
        events.add("released")
        ()
      )
    )
    val error = StringBuilder()
    val t     =
      new Thread:
        override def run(): Unit =
          try
            QueryToken.asQuery { token =>
              try op.drain()
              finally QueryToken.closing(token)(op.close())
            }
          catch
            case e: wvlet.lang.api.WvletLangException =>
              error.append(e.statusCode.toString)
    t.start()
    started.await(10, java.util.concurrent.TimeUnit.SECONDS)
    // Let the reader reach its wait for the part
    Thread.sleep(200)
    t.interrupt()
    t.join(10000)
    error.toString shouldBe "QUERY_CANCELLED"
    // A part that closing didn't wait for ends later
    Thread.sleep(800)
    events.toArray.toSeq shouldBe Seq("part ended", "released")
  }

  private val discarded = java.util.concurrent.ConcurrentLinkedQueue[Int]()

  /**
    * A morsel over 5 parts whose builds spilled, with a spill tail whose stage i joins the
    * partitions `stages(i)`: each task emits 10000 * (i + 1) + its partition. Returns the rows, and
    * for each task its stage and the tasks of every stage that had finished when it started
    */
  private def overStages(
      stages: Seq[Seq[Int]],
      failAt: Option[(Int, Int)] = None
  ): (Seq[Long], Seq[(Int, Seq[Int])], MorselOp) =
    import scala.jdk.CollectionConverters.*
    val finished = stages.map(_ => java.util.concurrent.atomic.AtomicInteger(0))
    val seen     = java.util.concurrent.ConcurrentLinkedQueue[(Int, Seq[Int])]()
    val tail     = MorselOp.Tail(
      (_, _) => x => x,
      splittable = true,
      stages =
        stages
          .zipWithIndex
          .map { (parts, i) =>
            MorselOp.Stage(
              i,
              () => parts,
              p =>
                seen.add((i, finished.map(_.get())))
                if failAt.contains((i, p)) then
                  throw IllegalStateException(s"failed at ${p}")
                // The first task of a stage ends last, so a stage started early would see it missing
                Thread.sleep(
                  if p == parts.head then
                    100
                  else
                    1
                )
                val b = Batch(Array(LongVec(PType.Int64, Array(10000L * (i + 1) + p), null)), 1)
                IteratorOp(
                  schema,
                  () =>
                    finished(i).incrementAndGet()
                    Iterator.single(b)
                  ,
                  "stage"
                )
              ,
              () => discarded.add(i)
            )
          }
          .toVector
    )
    val op = MorselOp(
      Seq(MorselOp.Segment(ScanOp(Splittable(5), schema, None, None), identity)),
      schema,
      runner,
      Nil,
      Nil,
      Nil,
      None,
      Nil,
      Seq(tail),
      stages.map(_ => () => true).toList
    )
    discarded.clear()
    (values(op), seen.asScala.toSeq, op)

  end overStages

  test("should run the stages of a spill tail one after the other, a task per evicted partition") {
    // The second build evicted nothing and the third one partition only
    val stages            = Seq((0 until 64).toSeq, Nil, Seq(17), Seq(3, 60))
    val (out, starts, op) = overStages(stages)
    out shouldBe
      (0L until 500L) ++ stages.zipWithIndex.flatMap((ps, i) => ps.map(p => 10000L * (i + 1) + p))
    op.tailTasks shouldBe 67
    discarded.toArray.toSeq shouldBe Seq(0, 1, 2, 3)
    starts.size shouldBe 67
    // Each task starts after every task of the stages before its own
    starts.foreach { (i, done) =>
      (0 until i).foreach(k => done(k) shouldBe stages(k).size)
    }
  }

  test("should end when no stage has a partition to join, and rethrow a failing stage") {
    overStages(Seq(Nil, Nil))._1 shouldBe (0L until 500L)
    intercept[IllegalStateException] {
      overStages(Seq((0 until 64).toSeq, Seq(1, 2)), failAt = Some((0, 40)))
    }
    // The stage that never ran drops its files too
    discarded.toArray.toSeq shouldBe Seq(0, 1)
  }

  test("should run the whole tail on the calling thread when a spilled build has no stage") {
    // Of three builds, the second has no stage: it spilled or not
    Seq(true, false).foreach { secondSpilled =>
      val ran           = java.util.concurrent.ConcurrentLinkedQueue[String]()
      def stage(i: Int) = MorselOp.Stage(
        i,
        () => Seq(0, 1),
        p =>
          ran.add(s"stage ${i}")
          IteratorOp(schema, () => Iterator.empty, "stage")
        ,
        () => ()
      )
      val tail = MorselOp.Tail(
        (from, until) =>
          x =>
            ran.add(s"tail ${from} ${until == Int.MaxValue} ${Thread.currentThread().getName}")
            x
        ,
        splittable = true,
        stages = Vector(stage(0), stage(2))
      )
      val op = MorselOp(
        Seq(MorselOp.Segment(ScanOp(Splittable(5), schema, None, None), identity)),
        schema,
        runner,
        Nil,
        Nil,
        Nil,
        None,
        Nil,
        Seq(tail),
        List(() => true, () => secondSpilled, () => true)
      )
      values(op) shouldBe (0L until 500L)
      if secondSpilled then
        ran.toArray.toSeq shouldBe Seq(s"tail 0 true ${Thread.currentThread().getName}")
      else
        ran.toArray.toSeq shouldBe Seq("stage 0", "stage 0", "stage 2", "stage 2")
    }
  }

  test("should wait for the task whose result it waited for when that wait was interrupted") {
    // Closing drops what the stage reads only once its task ended, also the one being awaited
    val events  = java.util.concurrent.ConcurrentLinkedQueue[String]()
    val started = java.util.concurrent.CountDownLatch(1)
    val tail    = MorselOp.Tail(
      (_, _) => x => x,
      splittable = true,
      stages = Vector(
        MorselOp.Stage(
          0,
          () => Seq(0),
          _ =>
            started.countDown()
            Thread.sleep(700)
            events.add("task ended")
            IteratorOp(schema, () => Iterator.empty, "stage")
          ,
          () =>
            events.add("discarded")
            ()
        ),
        MorselOp.Stage(1, () => Nil, _ => null, () => ())
      )
    )
    val op = MorselOp(
      Seq(MorselOp.Segment(ScanOp(Splittable(5), schema, None, None), identity)),
      schema,
      runner,
      Nil,
      Nil,
      Nil,
      None,
      List(() =>
        events.add("freed")
        ()
      ),
      Seq(tail),
      List(() => true, () => true)
    )
    val error = StringBuilder()
    val t     =
      new Thread:
        override def run(): Unit =
          try
            QueryToken.asQuery { token =>
              try op.drain()
              finally QueryToken.closing(token)(op.close())
            }
          catch
            case e: wvlet.lang.api.WvletLangException =>
              error.append(e.statusCode.toString)
    t.start()
    started.await(10, java.util.concurrent.TimeUnit.SECONDS)
    // Let the consumer reach its wait for the task
    Thread.sleep(200)
    t.interrupt()
    t.join(10000)
    error.toString shouldBe "QUERY_CANCELLED"
    Thread.sleep(800)
    events.toArray.toSeq shouldBe Seq("task ended", "discarded", "freed")
  }

end MorselOpTest
