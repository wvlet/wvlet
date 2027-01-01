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
import wvlet.lang.engine.expr.ExprId
import wvlet.lang.engine.expr.VExpr
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import java.io.File
import java.nio.file.Files

/**
  * A join build that was refused memory while it read its input: back in memory when it wrote
  * nothing out (`unspill_unevicted_build`), and with an in-memory build's filters when it did
  * (`spilled_build_row_filter`)
  */
class SpilledBuildTest extends UniTest:
  private val spillRoot = Files.createTempDirectory("wvlet-spilled-build-test").toFile

  override def afterAll: Unit =
    def rm(f: File): Unit =
      Option(f.listFiles()).foreach(_.foreach(rm))
      f.delete()
    rm(spillRoot)

  private def spillFolders: Seq[String] = Option(spillRoot.list()).map(_.toSeq).getOrElse(Nil)

  private val threshold = 8L << 20
  private val schema    = Schema(IndexedSeq(Field("k", PType.Int64), Field("v", PType.Int64)))
  private val joined    = Schema(schema.fields ++ schema.fields)

  // Keys 0 until `keys`, NULL every 11th row, in batches of 1000
  private def input(rows: Int, keys: Int): Seq[Batch] = (0 until rows)
    .grouped(1000)
    .map { r =>
      val k = LongVec(
        PType.Int64,
        r.map(i => (i % keys).toLong).toArray,
        r.map(_ % 11 == 0).toArray
      )
      Batch(Array[Vec](k, LongVec(PType.Int64, r.map(_.toLong).toArray, null)), r.size)
    }
    .toSeq

  private val probe = input(20000, 5000)
  private val build = input(8000, 3000)
  private val key   = ColRef(0, PType.Int64, "k")

  /** The build key, running `hook` the first time it is evaluated: when the build starts routing */
  private class HookKey(hook: () => Unit) extends VExpr:
    private var ran         = false
    def ptype: PType        = key.ptype
    def display: String     = key.display
    def id: ExprId          = key.id
    def eval(b: Batch): Vec =
      if !ran then
        ran = true
        hook()
      key.eval(b)

  private case class Outcome(
      rows: Seq[String],
      spilled: Boolean,
      builtBytes: Long,
      peakSpilled: Long,
      evicted: Long,
      unspilled: Long
  )

  /**
    * The join with another holder filling the spill threshold but for 300 KB, returning it when the
    * build is refused memory (`released`) or never
    */
  private def run(
      kind: JoinKind,
      unspill: Boolean = true,
      hogged: Boolean = true,
      released: Boolean = true,
      depth: Int = 0,
      tracked: Boolean = true,
      duringRead: HashJoinOp => Unit = _ => ()
  ): Outcome =
    val memory =
      if tracked then
        MemoryPool().newQuery().withSpill(threshold, spillRoot.getPath)
      else
        MemoryContext.NoOp
    val hog = memory.child()
    if tracked && hogged then
      hog.reserve(threshold - (300L << 10))
    val evicted   = JoinSpill.partitionsEvicted.get()
    val unspilled = JoinSpill.unspilled.get()
    MemoryContext.withCurrent(memory) {
      var j: HashJoinOp = null
      val rightKey      =
        if tracked then
          HookKey(() =>
            if released then
              hog.release()
          )
        else
          key
      val right = IteratorOp(
        schema,
        () =>
          build
            .iterator
            .map { b =>
              duringRead(j)
              b
            },
        "build"
      )
      j = HashJoinOp(
        IteratorOp(schema, () => probe.iterator, "probe"),
        right,
        IndexedSeq(key),
        IndexedSeq(rightKey),
        kind,
        None,
        if kind == JoinKind.Semi || kind == JoinKind.Anti then
          schema
        else
          joined
      ).withSpill(true).withUnspillUnevicted(unspill)
      j.joinBuild.spillDepth = depth
      try
        j.joinBuild.ensureBuilt()
        val built   = memory.reservedBytes
        val spilled = j.joinBuild.isSpilled
        val out     =
          j.drain()
            .flatMap(b => (0 until b.size).map(i => b.columns.map(_.get(i)).mkString("|")))
            .sorted
        Outcome(
          out,
          spilled,
          built,
          memory.spilledBytes,
          JoinSpill.partitionsEvicted.get() - evicted,
          JoinSpill.unspilled.get() - unspilled
        )
      finally
        j.close()
        memory.close()
    }

  end run

  private val kinds = Seq(
    JoinKind.Inner,
    JoinKind.Left,
    JoinKind.Right,
    JoinKind.Full,
    JoinKind.Semi,
    JoinKind.Anti
  )

  test("should return a build that was refused memory but evicted nothing to memory") {
    kinds.foreach { kind =>
      val inMemory = run(kind, hogged = false)
      inMemory.unspilled shouldBe 0L
      val r = run(kind)
      r.unspilled shouldBe 1L
      r.evicted shouldBe 0L
      r.spilled shouldBe false
      r.rows shouldBe inMemory.rows
      r.rows.size > 0 shouldBe true
      // The kept partitions' reservations were replaced by the table's, and the Bloom's returned
      r.builtBytes shouldBe inMemory.builtBytes
      r.peakSpilled shouldBe 0L
    }
    spillFolders shouldBe Nil
  }

  test("should keep such a build spilled with the toggle off") {
    val r = run(JoinKind.Inner, unspill = false)
    r.unspilled shouldBe 0L
    r.evicted shouldBe 0L
    r.spilled shouldBe true
    r.rows shouldBe run(JoinKind.Inner, hogged = false).rows
    spillFolders shouldBe Nil
  }

  test("should leave a build with evicted partitions spilled") {
    kinds.foreach { kind =>
      val r = run(kind, released = false)
      r.evicted > 0 shouldBe true
      r.unspilled shouldBe 0L
      r.spilled shouldBe true
      r.rows shouldBe run(kind, hogged = false).rows
    }
    spillFolders shouldBe Nil
  }

  test("should return the build of a split partition to memory by the same rule") {
    val r = run(JoinKind.Inner, depth = 1)
    r.unspilled shouldBe 1L
    r.spilled shouldBe false
    r.rows shouldBe run(JoinKind.Inner, hogged = false).rows
    spillFolders shouldBe Nil
  }

  test("should not show a build as spilled before its state is final") {
    Seq(true, false).foreach { released =>
      var reads = 0
      run(
        JoinKind.Inner,
        released = released,
        duringRead =
          j =>
            reads += 1
            j.joinBuild.isSpilled shouldBe false
      )
      reads shouldBe build.size
    }
  }

  /** The build key, running `hook` when its type is first read once armed: in JoinSpill's making */
  private class TypeHookKey(hook: () => Unit, routing: () => Unit) extends VExpr:
    var armed        = false
    private var made = false
    def ptype: PType =
      if armed then
        armed = false
        hook()
        made = true
      key.ptype

    def display: String     = key.display
    def id: ExprId          = key.id
    def eval(b: Batch): Vec =
      if made then
        made = false
        routing()
      key.eval(b)

  test("should not refuse a second build while a refused one makes its spilled state") {
    def join(rows: Iterator[Batch], k: VExpr) = HashJoinOp(
      IteratorOp(schema, () => probe.iterator, "probe"),
      IteratorOp(schema, () => rows, "build"),
      IndexedSeq(key),
      IndexedSeq(k),
      JoinKind.Inner,
      None,
      joined
    ).withSpill(true)
    Seq(true, false).foreach { releaseFirst =>
      val memory = MemoryPool().newQuery().withSpill(threshold, spillRoot.getPath)
      MemoryContext.withCurrent(memory) {
        var evicted = -1L
        var routed  = -1L
        val small   = join(input(8000, 3000).iterator, key).withReleaseBeforeSpill(releaseFirst)
        val hook    = TypeHookKey(
          () =>
            // Another build runs while the large one, refused, makes its JoinSpill
            val e0 = JoinSpill.partitionsEvicted.get()
            small.joinBuild.ensureBuilt()
            evicted = JoinSpill.partitionsEvicted.get() - e0
          ,
          // The large build's first row is routed: what it held was returned by now
          () => routed = memory.reservedBytes
        )
        // Its input fills the threshold: the next batch is refused, and nothing fits beside it
        val batches = input(200000, 100000)
        val large   = join(
          batches
            .iterator
            .map { b =>
              hook.armed = evicted < 0 && memory.spillHeadroom < (64L << 10)
              b
            },
          hook
        ).withReleaseBeforeSpill(releaseFirst)
        large.joinBuild.ensureBuilt()
        large.joinBuild.isSpilled shouldBe true
        // Refused and written out with nothing of its own to give up, unless the large one released
        (evicted > 0) shouldBe !releaseFirst
        (routed >= 0 && routed < threshold / 2) shouldBe true
        small.joinBuild.isSpilled shouldBe !releaseFirst
        large.close()
        small.close()
        memory.close()
      }
    }
    spillFolders shouldBe Nil
  }

  test("should return its reservations and files when its input fails") {
    Seq(true, false).foreach { released =>
      val memory = MemoryPool().newQuery().withSpill(threshold, spillRoot.getPath)
      val hog    = memory.child()
      hog.reserve(threshold - (300L << 10))
      MemoryContext.withCurrent(memory) {
        val j = HashJoinOp(
          IteratorOp(schema, () => probe.iterator, "probe"),
          IteratorOp(
            schema,
            () =>
              build.iterator ++
                Iterator(0).map(_ => throw IllegalStateException("the input failed")),
            "build"
          ),
          IndexedSeq(key),
          IndexedSeq(
            HookKey(() =>
              if released then
                hog.release()
            )
          ),
          JoinKind.Inner,
          None,
          joined
        ).withSpill(true)
        intercept[IllegalStateException] {
          j.joinBuild.ensureBuilt()
        }
        memory.reservedBytes shouldBe hog.reservedBytes
        j.joinBuild.isSpilled shouldBe false
        // The folder goes with the query, its files at once
        val files = spillRoot.listFiles().flatMap(d => Option(d.list()).toSeq.flatten).toSeq
        files shouldBe Nil
        j.close()
      }
      memory.close()
    }
    spillFolders shouldBe Nil
  }

  private def longs(xs: Array[Long]): Batch = Batch(
    Array[Vec](LongVec(PType.Int64, xs, null)),
    xs.length
  )

  /** The filter a spilled build sets from key batches, and the bytes left reserved */
  private def filterOf(
      keys: Seq[Array[Long]],
      memory: MemoryContext,
      bitmaps: Boolean = true
  ): RowKeyFilter =
    val f  = RuntimeFilter(0, "k", (_, _) => None, rows = true)
    val ks = FilterKeys.of(Seq(f), IndexedSeq(key), bitmaps, memory)
    keys.foreach(xs => ks.add(longs(xs)))
    ks.set(TaskRunner.Sequential)
    f.rowFilter

  private def queryMemory(limit: Long = Long.MaxValue) = MemoryPool()
    .newQuery(limit)
    .withSpill(4L << 30, spillRoot.getPath)

  // MaxKeys + 100K distinct keys, every 5th value, shuffled, from a negative key up
  private lazy val manyKeys: Seq[Array[Long]] =
    val n   = RowKeyFilter.MaxKeys + 100000
    val all = Array.tabulate(n)(i => 5L * ((i.toLong * 1000003L) % n) - 1000003L)
    all.grouped(122880).toSeq

  test("should set the bitmap an in-memory build of the same keys sets past MaxKeys") {
    val all      = manyKeys.flatten.toArray
    val n        = all.length
    val expected =
      RowKeyFilter
        .of(longs(all).column(0), Array.range(0, n), n, all.min, all.max, largeBitmaps = true)
        .get
    expected.kind shouldBe RowKeyFilter.Kind.Bitmap
    val memory = queryMemory()
    val f      = filterOf(manyKeys, memory)
    f.kind shouldBe RowKeyFilter.Kind.Bitmap
    val last = all.max + 200
    var x    = all.min - 200
    var diff = 0
    while x <= last do
      if f.mayContain(x) != expected.mayContain(x) then
        diff += 1
      x += 1
    diff shouldBe 0
    f.acceptedIn(all.min, all.max) shouldBe expected.acceptedIn(all.min, all.max)
    // Reserved until the build's memory is released
    memory.reservedBytes > 0 shouldBe true
    memory.close()
    val off = filterOf(manyKeys, queryMemory(), bitmaps = false)
    off.kind shouldBe RowKeyFilter.Kind.Range
  }

  test("should set a range when the keys outgrow the bitmap, also after it was started") {
    val memory = queryMemory()
    val f      = filterOf(manyKeys :+ Array(RowKeyFilter.MaxLargeBitmapBits * 2), memory)
    f.kind shouldBe RowKeyFilter.Kind.Range
    f.mayContain(RowKeyFilter.MaxLargeBitmapBits) shouldBe true
    memory.reservedBytes shouldBe 0L
    memory.close()
  }

  test("should set a range instead of failing a query at its memory limit") {
    // The bitmap takes ~2.7 MB
    val memory = queryMemory(limit = 1L << 20)
    filterOf(manyKeys, memory).kind shouldBe RowKeyFilter.Kind.Range
    memory.reservedBytes shouldBe 0L
    memory.close()
    // A pool at its capacity refuses it too, without killing the query
    val full = MemoryPool(capacityBytes = 1L << 20)
      .newQuery()
      .withSpill(1L << 30, spillRoot.getPath)
    filterOf(manyKeys, full).kind shouldBe RowKeyFilter.Kind.Range
    full.isKilled shouldBe false
    full.reservedBytes shouldBe 0L
    full.close()
  }

  test("should hold the bitmap of a spilled build past the spill threshold") {
    // tryReserve refuses everything here, as it does when the build is refused memory
    val memory = MemoryPool().newQuery().withSpill(1L << 30, spillRoot.getPath)
    val hog    = memory.child()
    hog.reserve(1L << 30)
    filterOf(manyKeys, memory).kind shouldBe RowKeyFilter.Kind.Bitmap
    memory.close()
  }

  test("should grow a bitmap both ways and find exactly its keys") {
    val rnd = scala.util.Random(7)
    (0 until 200).foreach { round =>
      val memory = queryMemory()
      val max    = 1L << (7 + rnd.nextInt(12))
      val b      = SpilledKeyBitmap(max, memory)
      val origin = rnd.nextInt(2000000).toLong - 1000000L
      var keys   = Set.empty[Long]
      (0 until 1 + rnd.nextInt(12)).foreach { _ =>
        val xs = Array.fill(1 + rnd.nextInt(20))(origin + rnd.nextInt((max * 11 / 20).toInt))
        keys ++= xs
        val v = LongVec(PType.Int64, xs, null)
        b.add(v, Array.range(0, xs.length), xs.length, xs.min, xs.max)
      }
      val f = b.filter(keys.size).get
      ((keys.min - 130) to (keys.max + 130)).filter(f.mayContain).toSet shouldBe keys
      b.release()
      memory.reservedBytes shouldBe 0L
      memory.close()
    }
  }

  test("should drop a bitmap at its cap and at the ends of the Long range") {
    def add(b: SpilledKeyBitmap, xs: Long*): Unit =
      val a = xs.toArray
      b.add(LongVec(PType.Int64, a, null), Array.range(0, a.length), a.length, a.min, a.max)
    val fits = SpilledKeyBitmap(1024, queryMemory())
    add(fits, 63, 63 + 1023)
    fits.filter(2).map(f => (f.mayContain(63), f.mayContain(64), f.mayContain(1086))) shouldBe
      Some((true, false, true))
    val wide = SpilledKeyBitmap(1024, queryMemory())
    add(wide, 63, 63 + 1024)
    wide.isDropped shouldBe true
    wide.filter(2) shouldBe None
    val over = SpilledKeyBitmap(1024, queryMemory())
    add(over, Long.MinValue, Long.MaxValue)
    over.filter(2) shouldBe None
    val low = SpilledKeyBitmap(1024, queryMemory())
    add(low, Long.MinValue, Long.MinValue + 70)
    low.filter(2).map(f => (f.mayContain(Long.MinValue), f.mayContain(Long.MinValue + 1))) shouldBe
      Some((true, false))
    val high = SpilledKeyBitmap(1024, queryMemory())
    add(high, Long.MaxValue)
    add(high, Long.MaxValue - 900)
    high.filter(2).map(f => (f.mayContain(Long.MaxValue), f.mayContain(Long.MaxValue - 1))) shouldBe
      Some((true, false))
  }

  test("should reserve if there is room, also beside another reservation") {
    val memory = MemoryPool().newQuery(1000L).withSpill(10L, spillRoot.getPath)
    val a      = memory.child()
    val b      = a.child()
    b.reserveIfRoom(600) shouldBe true
    b.reserveIfRoom(401) shouldBe false
    (memory.reservedBytes, a.reservedBytes, b.reservedBytes) shouldBe (600L, 600L, 600L)
    b.reserveIfRoom(400) shouldBe true
    memory.peakBytes shouldBe 1000L
    b.release()
    (memory.reservedBytes, a.reservedBytes) shouldBe (0L, 0L)
    memory.close()
  }

  test("should drop the bitmap of a spilled build with the build") {
    val limit  = 256L << 20
    val memory = MemoryPool().newQuery().withSpill(limit, spillRoot.getPath)
    val hog    = memory.child()
    hog.reserve(limit - (300L << 10))
    val filter = RuntimeFilter(0, "k", (_, _) => None, rows = true)
    val single = Schema(IndexedSeq(Field("k", PType.Int64)))
    MemoryContext.withCurrent(memory) {
      val j = HashJoinOp(
        BatchesOp(single, Nil),
        IteratorOp(single, () => manyKeys.iterator.map(longs), "build"),
        IndexedSeq(key),
        IndexedSeq(HookKey(() => hog.release())),
        JoinKind.Inner,
        None,
        Schema(single.fields ++ single.fields),
        runtimeFilters = Seq(filter)
      ).withSpill(true)
        .withUnspillUnevicted(false)
        .withLargeRowFilters(true)
        .withSpilledRowFilters(true)
      j.joinBuild.ensureBuilt()
      j.joinBuild.isSpilled shouldBe true
      filter.rowFilter.kind shouldBe RowKeyFilter.Kind.Bitmap
      try j.drain()
      finally j.close()
      // The range takes no memory and stays
      Option(filter.rowFilter).exists(_.kind == RowKeyFilter.Kind.Bitmap) shouldBe false
    }
    memory.close()
  }

  test("should not hold the texts of a build, which set no filter") {
    val f     = RuntimeFilter(0, "k", (_, _) => None, rows = true)
    val texts = ColRef(0, PType.Str, "k")
    val ks    = FilterKeys.of(Seq(f), IndexedSeq(texts), true, queryMemory())
    ks.add(Batch(Array[Vec](StrVec(Array("a", "b"), null)), 2))
    ks.heldKeys shouldBe 0L
    ks.set(TaskRunner.Sequential)
    Option(f.rowFilter) shouldBe None
    val numbers = FilterKeys.of(Seq(f), IndexedSeq(key), true, queryMemory())
    numbers.add(longs(Array(1L, 2L)))
    numbers.heldKeys shouldBe 2L
  }

end SpilledBuildTest
