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

import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.exec.WireInput
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

/** Runtime join filters across stages ([[JoinFilters]]) */
class JoinFiltersTest extends UniTest:
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = List("spec/tpch"), workEnv = WorkEnv("spec/tpch"))
  )

  private val engine =
    val e = WvletEngine(baseDir = "spec/tpch")
    EngineTPCHBench
      .tables
      .foreach(t => e.catalog.registerParquet(t, s"spec/tpch/data/${t}.parquet"))
    e

  // q3 with every join partitioned
  private def q3: StagePlan = cut("q3.wv")

  private def cut(file: String): StagePlan =
    val unit      = compiler.localCompilationUnits.find(_.sourceFile.fileName == file).get
    val ctx       = compiler.compileSingleUnit(unit).context
    given Context = ctx
    val plan      = engine.runtimePlan(GenSQL.expand(EngineTPCHBench.queryOf(unit).get, ctx))
    StageCutter(CutOptions().withTasks(4).withBroadcastRows(0).withBroadcastBytes(0)).cut(plan)

  private def all(n: RuntimePlan): Seq[RuntimePlan] = n +: n.children.flatMap(all)

  // The topmost filter over each scan and its own filters: where a join filter goes
  private def keyFilters(n: RuntimePlan): Seq[VExpr] =
    def scanned(x: RuntimePlan): Boolean =
      x match
        case _: RuntimePlan.Scan =>
          true
        case RuntimePlan.Filter(c, _, _) =>
          scanned(c)
        case _ =>
          false
    n match
      case RuntimePlan.Filter(c, e, _) if scanned(c) =>
        Seq(e.expr)
      case other =>
        other.children.flatMap(keyFilters)

  test("should find probe scan stages of partitioned joins with small builds") {
    val plan    = q3
    val filters = JoinFilters.find(plan, maxBuildRows = 1e9)
    debug(plan.explain)
    filters.nonEmpty shouldBe true
    filters.foreach { f =>
      // The probe reads scans only, and waits for a build it doesn't feed
      plan.stages(f.probe).inputs.isEmpty shouldBe true
      (f.build != f.probe) shouldBe true
      plan.stages(f.build).output.asInstanceOf[ExchangePartitioning.Hash].keys shouldContain
        f.buildColumn
    }
    // Builds estimated larger than the limit give none
    JoinFilters.find(plan, maxBuildRows = 0).isEmpty shouldBe true
  }

  test("should read only the build keys in the probe stage") {
    val plan  = q3
    val f     = JoinFilters.find(plan, maxBuildRows = 1e9).head
    val probe = plan.stages(f.probe)
    // Few keys with gaps: an IN list over the scan, and a row-group range on the scan
    val few = JoinFilters(probe, f, KeyStats(3, 40, Some(IndexedSeq(3L, 7L, 40L))))
    val in  = keyFilters(few.plan)
    in.size shouldBe 1
    in.head.isInstanceOf[InList] shouldBe true
    all(few.plan)
      .collect { case s: RuntimePlan.Scan =>
        s.filter
      }
      .flatten
      .nonEmpty shouldBe true
    // Many keys: their range
    val many = JoinFilters(probe, f, KeyStats(3, 40, None))
    keyFilters(many.plan).exists(_.isInstanceOf[AndExpr]) shouldBe true
    // A range as wide as the probe column's drops nothing; a list or a narrow range does
    JoinFilters.selective(probe, f, KeyStats(Long.MinValue / 4, Long.MaxValue / 4, None)) shouldBe
      false
    JoinFilters.selective(probe, f, KeyStats(3, 40, Some(IndexedSeq(3L, 7L, 40L)))) shouldBe true
    JoinFilters.selective(probe, f, KeyStats(3, 4, None)) shouldBe true
    // The rewritten fragment ships
    FragmentCodec.decode(FragmentCodec.encode(few.plan)).explain shouldBe few.plan.explain
  }

  test("should collect and merge integer key statistics") {
    val c = KeyStatsCollector(0)
    c.add(
      Batch(Array[Vec](IntVec(PType.Int32, Array(5, 2, 9, 2), Array(false, false, false, true))), 4)
    )
    c.result shouldBe Some(KeyStats(2, 9, Some(IndexedSeq(2L, 5L, 9L))))
    KeyStats(2, 9, Some(IndexedSeq(2L, 9L))).merge(KeyStats(1, 3, None)) shouldBe
      KeyStats(1, 9, None)
    KeyStats.empty.merge(KeyStats(4, 4, Some(IndexedSeq(4L)))) shouldBe
      KeyStats(4, 4, Some(IndexedSeq(4L)))
    val s = KeyStatsCollector(0)
    s.add(Batch(Array[Vec](DoubleVec(Array(1.5), Array(false))), 1))
    s.result shouldBe None
  }

  test("should report the same filter from the keys' hashes as from the filter's words") {
    val words = 1 << 16
    val rnd   = scala.util.Random(7)
    // Up to words / 8 keys stay hashes; one more makes the filter
    for n <- Seq(0, 1, 2, 1000, 1025, 8191, 8192, 8193, 40_000) do
      val keys                     = Array.fill(n)(rnd.nextLong() >> rnd.nextInt(60))
      val all                      = keys ++ keys.take(n / 10)
      def collect(sparse: Boolean) =
        val c = KeyStatsCollector(0, words, sparse)
        all
          .grouped(700)
          .foreach(k => c.add(Batch(Array[Vec](LongVec(PType.Int64, k, null)), k.length)))
        c.result shouldBe c.result
        c.result.get
      val dense  = collect(false)
      val sparse = collect(true)
      sparse.noBlooms() shouldBe dense.noBlooms()
      sparse.packed.isDefined shouldBe all.length <= 8192
      def bytes(k: KeyStats) =
        ClusterWire.write(ClusterWire.writeKeys(_, Some(k), packed = true)).toSeq
      // Without keys, a filter's words are written as a list of none
      if n > 0 then
        bytes(sparse) shouldBe bytes(dense)
      val bloom = sparse
        .packed
        .map { p =>
          val b = KeyBloom.empty(words)
          p.addTo(b)
          b
        }
        .orElse(sparse.bloom)
      bloom shouldBe dense.bloom
  }

  test("should filter by a Bloom filter of builds with many keys") {
    val plan  = q3
    val f     = JoinFilters.find(plan, maxBuildRows = 1e9).head
    val probe = plan.stages(f.probe)
    // Keys every 7 over a range as wide as the probe's: too many for a list, too wide a range
    def task(from: Int): KeyStats =
      val c    = KeyStatsCollector(0, bloomWords = 1024)
      val keys = Array.tabulate(1500)(i => (from + i * 2) * 7)
      c.add(Batch(Array[Vec](IntVec(PType.Int32, keys, null)), keys.length))
      c.result.get
    val a      = task(0)
    val merged = a.merge(task(1))
    merged.keys shouldBe None
    val bloom = merged.bloom.get
    (0 until 3000).forall(i => bloom.mayContain(i * 7L)) shouldBe true
    // About 3000 keys, and few other values
    (bloom.keys > 2700 && bloom.keys < 3300) shouldBe true
    (0 until 3000).count(i => bloom.mayContain(i * 7L + 3)) < 100 shouldBe true
    // Few keys (here 10) over a wide range filter by their Bloom filter, not by the range
    val few = KeyBloom.empty(1024)
    (1 to 10).foreach(i => few.add(i * 1000L))
    val wide = KeyStats(Long.MinValue / 4, Long.MaxValue / 4, None, Some(few))
    JoinFilters.selective(probe, f, wide) shouldBe true
    JoinFilters.selective(probe, f, wide.copy(bloom = None)) shouldBe false
    // A filter too full to drop rows is not used
    val full = wide.copy(bloom = Some(KeyBloom(Array.fill(1024)(-1L))))
    JoinFilters.selective(probe, f, full) shouldBe false
    // The probe reads the keys in its range and in the filter
    val next  = JoinFilters(probe, f, merged)
    val conds = keyFilters(next.plan)
    conds.size shouldBe 1
    val in = conds
      .head
      .asInstanceOf[AndExpr]
      .children
      .collect { case b: InKeyBloom =>
        b
      }
    in.size shouldBe 1
    val probeKeys = Array(0, 7, 3, 20993, 20994)
    val out       = in
      .head
      .copy(child = ColRef(0, PType.Int32, "k"))
      .eval(
        Batch(
          Array[Vec](IntVec(PType.Int32, probeKeys, Array(false, false, false, false, true))),
          5
        )
      )
    (0 until 5).map(out.asInstanceOf[BoolVec].values(_)) shouldBe
      IndexedSeq(true, true, false, true, false)
    FragmentCodec.decode(FragmentCodec.encode(next.plan)).explain shouldBe next.plan.explain
    // A filter written as an id, read from the worker's copy
    val shared = scala.collection.mutable.Map.empty[Long, KeyBloom]
    val byId   = FragmentCodec.encode(
      next.plan,
      blooms =
        b =>
          shared(7L) = b
          Some(7L)
    )
    (byId.length < FragmentCodec.encode(next.plan).length) shouldBe true
    FragmentCodec.decode(byId, blooms = shared).explain shouldBe next.plan.explain
    intercept[IllegalStateException](FragmentCodec.decode(byId))
    // Builds with keys of other sizes don't merge filters
    a.merge(a.copy(bloom = Some(KeyBloom.empty(2048)))).bloom shouldBe None
    KeyBloom.wordsFor(1) shouldBe KeyBloom.MinWords
    KeyBloom.wordsFor(1e6) shouldBe (1 << 18)
    KeyBloom.wordsFor(1e12) shouldBe KeyBloom.MaxWords
  }

  test("should offer a filter per join key and choose the one passing the fewest rows") {
    // q9 joins lineitem to green partsupp on (suppkey, partkey): the part keys filter
    val plan = cut("q9.wv")
    val fs   = JoinFilters.candidates(plan, maxBuildRows = 1e9).filter(_.size > 1)
    debug(plan.explain)
    fs.nonEmpty shouldBe true
    fs.foreach { c =>
      c.map(_.build).distinct.size shouldBe 1
      c.map(_.probe).distinct.size shouldBe 1
      c.map(_.buildColumn).distinct.size shouldBe c.size
    }
    val c     = fs.head
    val probe = plan.stages(c.head.probe)
    // The build joins part and partsupp: bounded by partsupp's rows, a quarter of lineitem's
    JoinFilters.boundRows(plan, c.head.build) shouldBe
      wvlet.lang.engine.runtime.Stats.rows(plan.stages(1).plan)
    JoinFilters.worthWaiting(plan, c.head) shouldBe true
    val few = KeyStats(1, 100, Some(IndexedSeq(1L, 50L, 100L)))
    val all = KeyStats(Long.MinValue / 4, Long.MaxValue / 4, None)
    JoinFilters.passShare(probe, c(0), KeyStats.empty) shouldBe 0.0
    (JoinFilters.passShare(probe, c(0), few) < JoinFilters.passShare(probe, c(1), all)) shouldBe
      true
  }

  test("should bound a build by its committed producers' rows") {
    val plan  = cut("q21.wv")
    val fs    = JoinFilters.candidates(plan, maxBuildRows = Double.MaxValue).map(_.head)
    val semis = fs.filter(f =>
      plan.stages(f.build).inputs.nonEmpty &&
        !JoinFilters.worthWaiting(plan, f, JoinFilters.LargeBloomProbeRatio)
    )
    debug(plan.explain)
    (semis.size >= 2) shouldBe true
    semis.foreach { f =>
      val few = (s: Int) => Option.when(plan.stages(f.build).inputs.exists(_.stage == s))(1.0)
      JoinFilters.boundRows(plan, f.build, few) shouldBe 1.0
      JoinFilters.worthWaiting(plan, f, JoinFilters.LargeBloomProbeRatio, few) shouldBe true
      JoinFilters.worthWaiting(
        plan,
        f,
        JoinFilters.LargeBloomProbeRatio,
        s => Option.when(s != f.build)(0.0)
      ) shouldBe true
    }
  }

  test("should fold a Bloom filter to fewer words holding the same keys") {
    val b = KeyBloom.empty(1 << 14)
    (0 until 500).foreach(k => b.add(k.toLong * 7919))
    val f = b.folded(1 << 10)
    f.words.length shouldBe (1 << 10)
    (0 until 500).forall(k => f.mayContain(k.toLong * 7919)) shouldBe true
    (f.keys - b.keys).abs < 50 shouldBe true
    b.folded(1 << 15) shouldBeTheSameInstanceAs b
    KeyBloom.wordsFor(b.keys, b.words.length) shouldBe (1 << 10)
  }

  test("should read back a packed Bloom filter of any density, never larger than an unpacked one") {
    def written(b: KeyBloom, packed: Boolean): Array[Byte] =
      val bytes = java.io.ByteArrayOutputStream()
      b.write(java.io.DataOutputStream(bytes), packed)
      bytes.toByteArray
    def read(a: Array[Byte]): KeyBloom          = KeyBloom.read(WireInput.Message(a))
    val r                                       = scala.util.Random(7)
    def ofKeys(words: Int, keys: Int): KeyBloom =
      val b = KeyBloom.empty(words)
      (0 until keys).foreach(_ => b.add(r.nextLong()))
      b
    // Gaps around the lengths a gap's bytes change at
    val gaps =
      val b = KeyBloom.empty(1 << 16)
      var i = 0
      Seq(0, 61, 62, 63, 64, 189, 190, 191, 192, 16446, 16447, 16448).foreach { g =>
        i += g
        b.words(i) = r.nextLong() | 1L
        i += 1
      }
      b
    // Words of every number of bits, the last bit included
    val bits    = KeyBloom(Array.tabulate(1024)(i => -1L << (i % 65).min(63)))
    val samples =
      Seq(gaps, bits, KeyBloom.empty(1024), KeyBloom(Array.fill(1024)(-1L))) ++
        Seq(0, 1, 100, 5000, 20000, 60000, 200000, 2000000).map(ofKeys(1 << 16, _))
    samples.foreach { b =>
      val packed = written(b, packed = true)
      read(packed) shouldBe b
      (packed.length <= written(b, packed = false).length) shouldBe true
    }
    // One task's keys of a filter sized for ten tasks' (4 words per 10 keys)
    val b = ofKeys(1 << 16, 26000)
    (written(b, packed = true).length * 2 < written(b, packed = false).length) shouldBe true
  }

end JoinFiltersTest
