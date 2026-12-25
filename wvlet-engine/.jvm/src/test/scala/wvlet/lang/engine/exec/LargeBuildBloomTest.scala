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

import wvlet.lang.engine.expr.ColRef
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import java.nio.file.Files

/**
  * The per-row filter of in-memory join builds past [[RowKeyFilter.MaxKeys]] rows whose key range
  * fits no bitmap (`large_build_bloom_filter`)
  */
class LargeBuildBloomTest extends UniTest:
  private val runner    = ThreadPoolRunner(4)
  private val spillRoot = Files.createTempDirectory("wvlet-large-bloom-test").toFile

  override def afterAll: Unit =
    runner.shutdown()
    spillRoot.delete()

  // Every 1000th value from a negative key up, shuffled: the range is far past any bitmap
  private val n                    = RowKeyFilter.MaxKeys + 100000
  private lazy val longs           = Array.tabulate(n)(i => 1000L * ((i * 1000003L) % n) - 5000000L)
  private lazy val rows            = Array.range(0, n)
  private def vec(xs: Array[Long]) = LongVec(PType.Int64, xs, null)

  private def bloomOf(
      keys: Vec,
      count: Int = n,
      r: TaskRunner = runner,
      reserve: Long => Boolean = _ => true
  ): Option[RowKeyFilter] =
    val (lo, hi) = JoinBuildSteps.keyRange(keys, rows, count, TaskRunner.Sequential).get
    RowKeyFilter.largeBloom(keys, rows, count, lo, hi, r, reserve)

  test("should keep every build key and few other values, filled in tasks") {
    val ints = IntVec(PType.Int32, longs.map(x => (x / 4).toInt), null)
    Seq(vec(longs) -> 1000L, ints -> 250L).foreach { (keys, step) =>
      var reserved = 0L
      val f        =
        bloomOf(
          keys,
          reserve =
            b =>
              reserved = b
              true
        ).get
      f.kind shouldBe RowKeyFilter.Kind.Bloom
      reserved shouldBe (16L << 20)
      val out = new Array[Int](n)
      f.select(keys, null, n, out) shouldBe n
      // The values next to the keys: none is a key
      val others = Array.tabulate(n - 1)(i => -5000000L * step / 1000 + step * i + 1)
      val kept   = f.select(vec(others), null, others.length, out)
      (kept.toDouble / others.length < 0.03) shouldBe true
    }
  }

  test("should make no filter that can't help or has no room") {
    val keys = vec(longs)
    bloomOf(keys).isDefined shouldBe true
    bloomOf(keys, reserve = _ => false) shouldBe None
    bloomOf(keys, r = TaskRunner.Sequential) shouldBe None
    // Every second value or more of the range is a key
    bloomOf(vec(Array.tabulate(n)(i => i * 2L))) shouldBe None
  }

  private val schema = Schema(IndexedSeq(Field("k", PType.Int64)))

  /** The kind of the filter a build sets, and what the query holds with it and once freed */
  private def built(
      blooms: Boolean = true,
      room: Long = Long.MaxValue
  ): (RowKeyFilter.Kind, Long, Long) =
    val memory = MemoryPool().newQuery().withSpill(4L << 30, spillRoot.getPath)
    MemoryContext.withCurrent(memory) {
      val f   = RuntimeFilter(0, "k", (_, _) => None, rows = true)
      val hog = memory.child()
      val b   = JoinBuild(
        IteratorOp(
          schema,
          () =>
            Iterator(Batch(Array[Vec](vec(longs)), n)) ++
              Iterator(0).flatMap { _ =>
                // The input is read: leave this much room to the build
                if room < memory.spillHeadroom then
                  hog.reserve(memory.spillHeadroom - room)
                Nil
              },
          "build"
        ),
        IndexedSeq(ColRef(0, PType.Int64, "k")),
        runner = runner,
        filters = Seq(f)
      )
      b.spill = true
      b.largeBloomFilters = blooms
      b.ensureBuilt()
      b.isSpilled shouldBe false
      val kind = f.rowFilter.kind
      val held = memory.reservedBytes - hog.reservedBytes
      hog.release()
      b.free()
      if kind == RowKeyFilter.Kind.Bloom then
        // Nothing keeps the words that were returned
        f.rowFilter shouldBe null
      val left = memory.reservedBytes
      memory.close()
      (kind, held, left)
    }

  end built

  test("should count the filter until the build is freed, and do without it for lack of room") {
    val (kind, held, left)  = built()
    val (off, heldOff, _)   = built(blooms = false)
    val (full, heldFull, _) = built(room = 1L << 20)
    kind shouldBe RowKeyFilter.Kind.Bloom
    off shouldBe RowKeyFilter.Kind.Range
    full shouldBe RowKeyFilter.Kind.Range
    held - heldOff shouldBe (16L << 20)
    heldFull shouldBe heldOff
    left shouldBe 0L
  }

  test("should leave a query that can't spill the room its join table needs") {
    def run(limit: Long): (RowKeyFilter.Kind, Long) =
      val memory = MemoryPool().newQuery(limit)
      MemoryContext.withCurrent(memory) {
        val f = RuntimeFilter(0, "k", (_, _) => None, rows = true)
        val b = JoinBuild(
          IteratorOp(schema, () => Iterator(Batch(Array[Vec](vec(longs)), n)), "build"),
          IndexedSeq(ColRef(0, PType.Int64, "k")),
          runner = runner,
          filters = Seq(f)
        )
        b.ensureBuilt()
        val r = (f.rowFilter.kind, memory.peakBytes)
        memory.close()
        r
      }
    val (kind, peak) = run(Long.MaxValue)
    kind shouldBe RowKeyFilter.Kind.Bloom
    // Without the 16 MB of the filter the build just fits, and must not fail for it
    run(peak - (16L << 20))._1 shouldBe RowKeyFilter.Kind.Range
  }

end LargeBuildBloomTest
