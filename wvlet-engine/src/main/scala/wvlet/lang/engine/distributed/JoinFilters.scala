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

import wvlet.lang.engine.expr.*
import wvlet.lang.engine.exec.JoinKind
import wvlet.lang.engine.exec.RowKeyFilter
import wvlet.lang.engine.exec.WireInput
import wvlet.lang.engine.plan.ScanFilters
import wvlet.lang.engine.runtime.*
import wvlet.lang.engine.runtime.RuntimePlan.*
import wvlet.lang.engine.vector.*

import scala.collection.mutable

/**
  * The integer join keys a build task wrote to its output column: their range, and their distinct
  * values when at most [[JoinFilters.MaxKeys]] (None: more). `min > max` when it wrote no key. With
  * `distributed_bloom_join_filters`, `bloom` also holds every key, for builds with more keys than a
  * list takes. A task may report its filter as `packed` instead
  */
final case class KeyStats(
    min: Long,
    max: Long,
    keys: Option[IndexedSeq[Long]],
    bloom: Option[KeyBloom] = None,
    packed: Option[PackedBloom] = None
):
  def isEmpty: Boolean = min > max

  def noBlooms(): KeyStats = copy(bloom = None, packed = None)

  /** The keys of both tasks */
  def merge(o: KeyStats): KeyStats = KeyStats(
    math.min(min, o.min),
    math.max(max, o.max),
    for
      a <- keys
      b <- o.keys
      u = (a ++ b).distinct
      if u.size <= JoinFilters.MaxKeys
    yield u,
    for
      a <- bloom
      b <- o.bloom
      if a.words.length == b.words.length
    yield a | b
  )

/**
  * A blocked Bloom filter of integer keys: one 64-bit word per key, 4 bits set in it, the hashing
  * of [[RowKeyFilter]]. `words` is a power of two; filters of the same size merge by OR
  */
final class KeyBloom(val words: Array[Long]):
  private val shift = 64 - Integer.numberOfTrailingZeros(words.length)

  def add(x: Long): Unit = addHash(RowKeyFilter.mix(x))

  /** Adds the key whose [[RowKeyFilter.mix]] is `h` */
  def addHash(h: Long): Unit =
    val i = (h >>> shift).toInt
    words(i) |= RowKeyFilter.maskOf(h)

  /** Whether `x` may be a key: true for every key added */
  def mayContain(x: Long): Boolean =
    val h = RowKeyFilter.mix(x)
    val m = RowKeyFilter.maskOf(h)
    (words((h >>> shift).toInt) & m) == m

  def |(o: KeyBloom): KeyBloom = KeyBloom(Array.tabulate(words.length)(i => words(i) | o.words(i)))

  /**
    * The filter in `n` words (a power of two, at most as many): each word ORs the words whose index
    * it prefixes, as a key's word is the top bits of its hash. Holds every key this holds
    */
  def folded(n: Int): KeyBloom =
    if n >= words.length then
      this
    else
      val f     = KeyBloom.empty(n)
      val ratio = words.length / n
      var i     = 0
      while i < words.length do
        f.words(i / ratio) |= words(i)
        i += 1
      f

  /** Adds the keys of `o`, a filter of as many words */
  def addAll(o: KeyBloom): Unit =
    var i = 0
    while i < words.length do
      words(i) |= o.words(i)
      i += 1

  /**
    * Its words, by index when under half are set (a build task's filter sets few). With `packed`,
    * the set words as [[PackedBloom]] when that is smaller
    */
  def write(out: java.io.DataOutput, packed: Boolean = false): Unit =
    val set  = words.count(_ != 0)
    val size =
      if packed then
        packedBytes
      else
        Long.MaxValue
    if size < math.min(words.length * 8L, set * 12L) then
      PackedBloom(words.length, pack(size.toInt)).write(out)
    else
      writeWords(out, set)

  // The bytes [[pack]] takes
  private def packedBytes: Long =
    var n    = 0L
    var last = -1
    var i    = 0
    while i < words.length do
      val w = words(i)
      if w != 0 then
        val bits = java.lang.Long.bitCount(w)
        n += PackedBloom.gapBytes(i - last - 1) + PackedBloom.wordBytes(PackedBloom.kindOf(bits))
        last = i
      i += 1
    n

  private def pack(size: Int): Array[Byte] =
    val p = PackedBloom.Builder(size)
    var i = 0
    while i < words.length do
      if words(i) != 0 then
        p.add(i, words(i))
      i += 1
    p.result

  private def writeWords(out: java.io.DataOutput, set: Int): Unit =
    val sparse = set < words.length / 2
    out.writeInt(words.length)
    out.writeInt(
      if sparse then
        set
      else
        -1
    )
    if sparse then
      var i = 0
      while i < words.length do
        if words(i) != 0 then
          out.writeInt(i)
          out.writeLong(words(i))
        i += 1
    else
      words.foreach(out.writeLong)

  /** About how many distinct keys were added, from the share of bits still clear */
  def keys: Double =
    val bits  = words.length * 64.0
    var clear = 0L
    var i     = 0
    while i < words.length do
      clear += 64 - java.lang.Long.bitCount(words(i))
      i += 1
    if clear == 0 then
      Double.PositiveInfinity
    else
      -bits / 4 * math.log(clear / bits)

  override def equals(o: Any): Boolean =
    o match
      case b: KeyBloom =>
        java.util.Arrays.equals(words, b.words)
      case _ =>
        false

  override def hashCode: Int = java.util.Arrays.hashCode(words)

  override def toString: String = s"KeyBloom(${words.length} words, ~${keys.round} keys)"

end KeyBloom

object KeyBloom:
  /** Bits per expected key */
  val BitsPerKey: Int = 16

  /** The fewest and the most words of a filter (8 KB and 16 MB) */
  val MinWords: Int = 1 << 10
  val MaxWords: Int = 1 << 21

  /** The most words of a filter with `distributed_large_join_blooms` (128 MB) */
  val LargeMaxWords: Int = 1 << 24

  /** The words of a filter for about `rows` keys, at most `maxWords` */
  def wordsFor(rows: Double, maxWords: Int = MaxWords): Int =
    val want = math.max(rows, 1.0) * BitsPerKey / 64
    if want >= maxWords then
      maxWords
    else
      math.max(MinWords, Integer.highestOneBit(math.ceil(want).toInt - 1) << 1)

  def empty(words: Int): KeyBloom = KeyBloom(new Array[Long](words))

  /** A filter as [[KeyBloom.write]] wrote it */
  def read(in: WireInput.Message): KeyBloom =
    readPacked(in) match
      case Left(b) =>
        b
      case Right(p) =>
        in.expand(p.words * 8L)
        val b = empty(p.words)
        p.addTo(b)
        b

  /** A filter as [[KeyBloom.write]] wrote it, left packed when it came so */
  def readPacked(in: WireInput.Message): Either[KeyBloom, PackedBloom] =
    val n   = in.readInt()
    val set = in.readInt()
    // Few set words can make a large filter, but none larger than writers make
    if Integer.bitCount(n) != 1 || n < 0 || n > LargeMaxWords then
      WireInput.damaged(s"a filter of ${n} words")
    if set == PackedBloom.Tag then
      Right(PackedBloom.checked(n, WireInput.bytes(in)))
    else
      Left(readWords(in, n, set))

  private def readWords(in: WireInput.Message, n: Int, set: Int): KeyBloom =
    if set < 0 then
      WireInput.checkCount(n, 8, in.available())
    in.expand(n * 8L)
    val words = new Array[Long](n)
    if set >= 0 then
      for _ <- 0 until set do
        val i = in.readInt()
        words(i) = in.readLong()
    else
      words.indices.foreach(i => words(i) = in.readLong())
    KeyBloom(words)

end KeyBloom

/**
  * The set words of a [[KeyBloom]] of `words` words. Each is a byte of its kind (2 bits) and the
  * clear words before it (6 bits, from `LongGap` on followed by the rest, 7 bits per byte), then
  * the positions of its at most 4 or 8 bits in 3 or 6 bytes, or its 8 bytes. A word with one key
  * takes 4 bytes instead of 12
  */
final class PackedBloom(val words: Int, val bytes: Array[Byte]):
  /** Adds its keys to `b`, a filter of as many words */
  def addTo(b: KeyBloom): Unit = PackedBloom.foreach(bytes)((i, w) => b.words(i) |= w)

  /** Written in place of the words of a [[KeyBloom]], with a tag for the number of set words */
  def write(out: java.io.DataOutput): Unit =
    out.writeInt(words)
    out.writeInt(PackedBloom.Tag)
    out.writeInt(bytes.length)
    out.write(bytes)

  override def equals(o: Any): Boolean =
    o match
      case p: PackedBloom =>
        words == p.words && java.util.Arrays.equals(bytes, p.bytes)
      case _ =>
        false

  override def hashCode: Int = java.util.Arrays.hashCode(bytes)

end PackedBloom

object PackedBloom:
  private[distributed] final val Tag = -2
  private final val LongGap          = 63
  private final val WholeWord        = 2

  private[distributed] def kindOf(bits: Int): Int =
    if bits <= 4 then
      0
    else if bits <= 8 then
      1
    else
      WholeWord

  // The bytes after a word's gap
  private[distributed] def wordBytes(kind: Int): Int =
    if kind == WholeWord then
      8
    else
      3 * kind + 3

  // The bytes of a word's kind and gap
  private[distributed] def gapBytes(gap: Int): Int =
    if gap < LongGap then
      1
    else
      1 + math.max(1, (38 - Integer.numberOfLeadingZeros(gap - LongGap)) / 7)

  /** Packs words added by rising index, into an array of `size` bytes that grows as needed */
  private[distributed] final class Builder(size: Int):
    private var a    = new Array[Byte](math.max(size, 16))
    private var p    = 0
    private var last = -1

    def add(index: Int, w: Long): Unit =
      val kind = kindOf(java.lang.Long.bitCount(w))
      val gap  = index - last - 1
      last = index
      if p + 16 > a.length && p + gapBytes(gap) + wordBytes(kind) > a.length then
        a = java.util.Arrays.copyOf(a, a.length * 2)
      a(p) = (kind << 6 | math.min(gap, LongGap)).toByte
      p += 1
      if gap >= LongGap then
        var g = gap - LongGap
        while g >= 0x80 do
          a(p) = (g | 0x80).toByte
          p += 1
          g >>>= 7
        a(p) = g.toByte
        p += 1
      // The word, or the positions of its bits, 6 bits each, the last one repeated
      var v = w
      if kind != WholeWord then
        v = 0L
        var rest = w
        var bit  = 0
        var n    = 0
        while n < kind * 4 + 4 do
          if rest != 0 then
            bit = java.lang.Long.numberOfTrailingZeros(rest)
            rest &= rest - 1
          v |= bit.toLong << (6 * n)
          n += 1
      val end = p + wordBytes(kind)
      while p < end do
        a(p) = v.toByte
        v >>>= 8
        p += 1

    end add

    def result: Array[Byte] =
      if p == a.length then
        a
      else
        java.util.Arrays.copyOf(a, p)

  end Builder

  /**
    * The filter of `words` words of the keys whose [[RowKeyFilter.mix]] hashes are `hashes`, which
    * it reorders: what adding them to a [[KeyBloom]] and packing that gives, without its array
    */
  def of(words: Int, hashes: Array[Long]): PackedBloom =
    val n     = hashes.length
    val shift = 64 - Integer.numberOfTrailingZeros(words)
    // A hash's top bits are its word: sorted as unsigned, the words come by rising index
    var i = 0
    while i < n do
      hashes(i) ^= Long.MinValue
      i += 1
    java.util.Arrays.sort(hashes, 0, n)
    val out = Builder(math.min(n.toLong * 5, Int.MaxValue / 2).toInt)
    i = 0
    while i < n do
      val index = ((hashes(i) ^ Long.MinValue) >>> shift).toInt
      var w     = 0L
      while i < n && ((hashes(i) ^ Long.MinValue) >>> shift).toInt == index do
        w |= RowKeyFilter.maskOf(hashes(i) ^ Long.MinValue)
        i += 1
      out.add(index, w)
    PackedBloom(words, out.result)

  /** `bytes` as another process sent them, refused unless they hold words of a filter of `words` */
  private[distributed] def checked(words: Int, bytes: Array[Byte]): PackedBloom =
    foreach(bytes) { (i, _) =>
      if i < 0 || i >= words then
        WireInput.damaged(s"word ${i} of a filter of ${words} words")
    }
    PackedBloom(words, bytes)

  private inline def foreach(a: Array[Byte])(inline f: (Int, Long) => Unit): Unit =
    var p = 0
    var i = -1
    while p < a.length do
      val head = a(p)
      p += 1
      val kind = (head & 0xff) >>> 6
      var gap  = head & 0x3f
      if gap == LongGap then
        var shift = 0
        while a(p) < 0 do
          gap += (a(p) & 0x7f) << shift
          shift += 7
          p += 1
        gap += a(p) << shift
        p += 1
      i += gap + 1
      val n = wordBytes(kind)
      var v = 0L
      var k = 0
      while k < n do
        v |= (a(p + k) & 0xffL) << (8 * k)
        k += 1
      p += n
      if kind != WholeWord then
        var w = 0L
        k = 0
        while k < kind * 4 + 4 do
          w |= 1L << ((v >>> (6 * k)) & 63)
          k += 1
        v = w
      f(i, v)

  end foreach

end PackedBloom

object KeyStats:
  /**
    * The keys of all tasks: as [[KeyStats.merge]], with their Bloom filters ORed into one new
    * filter instead of a new one per task
    */
  def mergeAll(xs: Seq[KeyStats]): KeyStats =
    val merged = xs.map(_.noBlooms()).reduce(_.merge(_))
    val blooms = xs.flatMap(_.bloom)
    val bloom  =
      Option.when(
        blooms.size == xs.size && blooms.forall(_.words.length == blooms.head.words.length)
      ) {
        val b = KeyBloom.empty(blooms.head.words.length)
        blooms.foreach(b.addAll)
        b
      }
    merged.copy(bloom = bloom)

  val empty: KeyStats = KeyStats(Long.MaxValue, Long.MinValue, Some(IndexedSeq.empty))

/**
  * Collects the [[KeyStats]] of column `position` of a task's output batches; None when a value is
  * not an integer (a key type the filters don't cover). With `bloomWords > 0`, also a [[KeyBloom]]
  * of that many words.
  *
  * The words are set for the most rows the build may have, up to 128 MB of them, and a task often
  * finds few. With `sparse`, it keeps the hashes of its keys until they are
  * [[KeyStatsCollector.WordsPerHash]] times fewer than the words, and reports them as a
  * [[PackedBloom]]; only a task with more keys makes the filter
  */
final class KeyStatsCollector(position: Int, bloomWords: Int = 0, sparse: Boolean = false):
  private val maxHashes =
    if sparse then
      bloomWords / KeyStatsCollector.WordsPerHash
    else
      0

  private var hashes          = new Array[Long](math.min(maxHashes, 1024))
  private var hashed          = 0
  private var bloom: KeyBloom =
    if bloomWords > 0 && maxHashes == 0 then
      KeyBloom.empty(bloomWords)
    else
      null

  private var min    = Long.MaxValue
  private var max    = Long.MinValue
  private var keys   = scala.collection.mutable.LongMap.empty[Unit]
  private var failed = false

  def add(b: Batch): Unit =
    if !failed then
      var i = 0
      b.column(position) match
        case v: IntVec =>
          while i < b.size do
            if v.nulls == null || !v.nulls(i) then
              add(v.values(i).toLong)
            i += 1
        case v: LongVec if !v.ptype.isInstanceOf[PType.Decimal] =>
          while i < b.size do
            if v.nulls == null || !v.nulls(i) then
              add(v.values(i))
            i += 1
        case v =>
          addAll(v, b.size)

  private def addAll(v: Vec, n: Int): Unit =
    var i = 0
    while i < n && !failed do
      if !v.isNull(i) then
        v.get(i) match
          case x: Int =>
            add(x.toLong)
          case x: Long =>
            add(x)
          case _ =>
            failed = true
      i += 1

  private def add(x: Long): Unit =
    if x < min then
      min = x
    if x > max then
      max = x
    if bloom != null then
      bloom.add(x)
    else if maxHashes > 0 then
      addHash(RowKeyFilter.mix(x))
    if keys != null then
      keys.update(x, ())
      if keys.size > JoinFilters.MaxKeys then
        keys = null

  private def addHash(h: Long): Unit =
    if hashed == maxHashes then
      bloom = KeyBloom.empty(bloomWords)
      var i = 0
      while i < hashed do
        bloom.addHash(hashes(i))
        i += 1
      bloom.addHash(h)
      hashes = null
    else
      if hashed == hashes.length then
        hashes = java.util.Arrays.copyOf(hashes, math.min(hashed * 2, maxHashes))
      hashes(hashed) = h
      hashed += 1

  def result: Option[KeyStats] =
    Option.when(!failed)(
      KeyStats(
        min,
        max,
        Option(keys).map(_.keysIterator.toIndexedSeq.sorted),
        Option(bloom),
        Option.when(bloom == null && maxHashes > 0)(
          PackedBloom.of(bloomWords, java.util.Arrays.copyOf(hashes, hashed))
        )
      )
    )

end KeyStatsCollector

object KeyStatsCollector:
  /** Up to one hash per so many words is kept as a hash: an eighth of the filter's bytes */
  final val WordsPerHash = 8

/**
  * A runtime join filter across stages: a partitioned join that drops unmatched probe rows reads
  * its build from stage `build`, whose output column `buildColumn` holds the join key, and its
  * probe from stage `probe`, whose scan column `scanColumn` (a column id in the probe fragment)
  * holds the probe key. The probe stage waits until the build commits, and then reads only rows
  * whose key is in the build keys' range (and among them, when few)
  */
final case class StageJoinFilter(
    build: Int,
    buildColumn: Int,
    probe: Int,
    scanColumn: Int,
    ptype: PType
)

/**
  * Runtime join filters across stages (`design/distributed.md`, Re-planning): which probe stages
  * wait for which builds, and the probe fragment with the build keys' filters. The filter reaches
  * the probe's tasks through their fragment, so every attempt of a task reads the same rows
  */
object JoinFilters:
  /** Up to how many distinct build keys a probe filter lists in `IN (...)` */
  val MaxKeys: Int = 1024

  /**
    * The filters of `plan`: joins of a probe stage reading scans and broadcasts, which only that
    * join reads, and a build estimated at most `maxBuildRows` rows, on an integer or date key
    */
  def find(plan: StagePlan, maxBuildRows: Double): IndexedSeq[StageJoinFilter] = candidates(
    plan,
    maxBuildRows
  ).map(_.head)

  /**
    * Per probe stage, the filters of the first join that gives one: one per join key that is traced
    * to the probe's scan and the build's output, in key order
    */
  def candidates(plan: StagePlan, maxBuildRows: Double): IndexedSeq[IndexedSeq[StageJoinFilter]] =
    val found =
      for
        c <- plan.stages
        j <- joins(c.plan)
        fs = filtersOf(plan, c, j, maxBuildRows)
        if fs.nonEmpty
      yield fs
    found.groupBy(_.head.probe).values.map(_.head).toIndexedSeq.sortBy(_.head.probe)

  private def joins(p: RuntimePlan): Seq[Join] =
    p match
      case j: Join =>
        j +: p.children.flatMap(joins)
      case other =>
        other.children.flatMap(joins)

  private def filtersOf(
      plan: StagePlan,
      c: QueryStage,
      j: Join,
      maxBuildRows: Double
  ): IndexedSeq[StageJoinFilter] = Lowering
    .filteredProbe(j.kind, j.buildLeft)
    .toIndexedSeq
    .flatMap { probeLeft =>
      val (probeSide, buildSide, probeKeys, buildKeys) =
        if probeLeft then
          (j.left, j.right, j.leftKeys, j.rightKeys)
        else
          (j.right, j.left, j.rightKeys, j.leftKeys)
      val fs = probeKeys
        .indices
        .flatMap { i =>
          for
            (probe, pc) <- exchangeColumn(probeSide, probeKeys(i).expr)
            (build, bc) <- exchangeColumn(buildSide, buildKeys(i).expr)
            b = plan.stages(build)
            p = plan.stages(probe)
            if keyType(probeKeys(i).ptype) && probeKeys(i).ptype == buildKeys(i).ptype
            if hashedBy(b.output, bc)
            if p.tasks > 0 && plan.consumerOf(probe).exists(_._1.id == c.id)
            if p.inputs.forall(_.mode == ExchangeMode.Broadcast)
            if !dependsOn(plan, build, probe)
            if Stats.rows(b.plan) <= maxBuildRows
            scan <- scanColumn(p.plan, p.plan.output(pc).id.value)
          yield StageJoinFilter(build, bc, probe, scan, probeKeys(i).ptype)
        }
      // The filters of one join read one probe stage and one build
      fs.filter(f => f.build == fs.head.build && f.probe == fs.head.probe)
    }

  // Whether every row of a build key value is in one bucket, so the join reads the column as is
  private def hashedBy(o: ExchangePartitioning, column: Int): Boolean =
    o match
      case h: ExchangePartitioning.Hash =>
        h.keys.contains(column)
      case _ =>
        false

  private def keyType(t: PType): Boolean =
    t match
      case PType.Int32 | PType.Int64 | PType.Date =>
        true
      case _ =>
        false

  // The stage and output position that column expression `e` of `side` reads, when `side` is a
  // hashed read of an exchange input under projections of its columns
  private def exchangeColumn(side: RuntimePlan, e: VExpr): Option[(Int, Int)] =
    e match
      case r: ColRef =>
        side match
          case Scan(x: ExchangeInput, cols, _, _) if x.mode == ExchangeMode.Hash =>
            cols.indexWhere(_.id.value == r.index) match
              case -1 =>
                None
              case i =>
                Some(x.stage -> i)
          case Project(child, exprs, cols) =>
            cols.indexWhere(_.id.value == r.index) match
              case -1 =>
                None
              case i =>
                exchangeColumn(child, exprs(i).expr)
          case _ =>
            None
      case _ =>
        None

  // Whether stage `s` reads stage `target`, directly or through other stages
  private def dependsOn(plan: StagePlan, s: Int, target: Int): Boolean =
    val seen                    = mutable.Set.empty[Int]
    def reads(at: Int): Boolean =
      at == target || (seen.add(at) && plan.stages(at).inputs.exists(in => reads(in.stage)))
    reads(s)

  // The id of the scan column whose value column `id` of `p` holds in every row: through filters,
  // projections of columns, and the input of a join that keeps that input's rows apart
  private def scanColumn(p: RuntimePlan, id: Int): Option[Int] =
    p match
      case Scan(_: ExchangeInput, _, _, _) =>
        None
      case Scan(_, cols, _, _) =>
        cols.find(_.id.value == id).map(_ => id)
      case Filter(child, _, _) =>
        scanColumn(child, id)
      case Project(child, exprs, cols) =>
        cols.indexWhere(_.id.value == id) match
          case -1 =>
            None
          case i =>
            exprs(i).expr match
              case r: ColRef =>
                scanColumn(child, r.index)
              case _ =>
                None
      case j: Join if j.left.output.exists(_.id.value == id) =>
        j.kind match
          case JoinKind.Inner | JoinKind.Left | JoinKind.Semi | JoinKind.Anti | JoinKind.Cross =>
            scanColumn(j.left, id)
          case _ =>
            None
      case j: Join if j.right.output.exists(_.id.value == id) =>
        j.kind match
          case JoinKind.Inner | JoinKind.Cross =>
            scanColumn(j.right, id)
          case _ =>
            None
      case _ =>
        None

  /**
    * Whether `keys` drop enough probe rows to filter by: a list of keys, or a range of at most
    * [[MaxRangeShare]] of the probe column's range in its source statistics (a build range that
    * covers the probe's keys drops nothing, and only costs the filter)
    */
  def selective(p: QueryStage, f: StageJoinFilter, keys: KeyStats): Boolean =
    lazy val probeRange = scanOf(p.plan, f.scanColumn).flatMap(
      Stats.range(_, ColumnId(f.scanColumn))
    )
    def few(n: Double) = probeRange.forall((lo, hi) => n <= MaxRangeShare * (hi.toDouble - lo + 1))
    keys.isEmpty || listed(keys) || few(keys.max.toDouble - keys.min + 1) ||
    bloomOf(keys).exists(b => few(b.keys))

  /**
    * The Bloom filter of `keys` when it has room enough for them: at least [[MinBloomBits]] bits
    * per key, so it accepts few other values, or [[LargeMinBloomBits]] in a filter larger than
    * [[KeyBloom.MaxWords]]
    */
  private def bloomOf(keys: KeyStats): Option[KeyBloom] = keys
    .bloom
    .filter { b =>
      val minBits =
        if b.words.length > KeyBloom.MaxWords then
          LargeMinBloomBits
        else
          MinBloomBits
      b.keys * minBits <= b.words.length * 64.0
    }

  /**
    * About the share of the probe column's range that `keys` passes (1 when the range is unknown),
    * to choose between the keys of a join
    */
  def passShare(p: QueryStage, f: StageJoinFilter, keys: KeyStats): Double =
    val width = keys.max.toDouble - keys.min + 1
    val n     =
      if keys.isEmpty then
        0.0
      else if listed(keys) then
        keys.keys.get.size.toDouble
      else
        bloomOf(keys).fold(width)(b => math.min(width, b.keys))
    scanOf(p.plan, f.scanColumn)
      .flatMap(Stats.range(_, ColumnId(f.scanColumn)))
      .fold(1.0)((lo, hi) => math.min(1.0, n / (hi.toDouble - lo + 1)))

  /** The fewest bits per key of a Bloom filter that filters (about 2% false positives at 8) */
  val MinBloomBits: Int = 8

  /** The fewest bits per key of a filter larger than [[KeyBloom.MaxWords]] */
  val LargeMinBloomBits: Int = 6

  /**
    * Whether `distributed_bloom_join_filters` holds probe stage `f.probe` for its build: the probe
    * is estimated at least [[BloomProbeRatio]] times the build's rows, so reading fewer of its rows
    * is worth the wait
    */
  def worthWaiting(
      plan: StagePlan,
      f: StageJoinFilter,
      ratio: Double = BloomProbeRatio,
      known: Int => Option[Double] = _ => None
  ): Boolean = Stats.rows(plan.stages(f.probe).plan) >= ratio * boundRows(plan, f.build, known)

  /**
    * Whether `f`'s build stage ends in a HAVING filter over its aggregation (TPC-H q18's
    * `sum(l_quantity) > 300` per order): a barrier whose output size no estimate knows, but which
    * the filter usually makes small, so that a probe waiting for it reads few rows
    * (`distributed_having_build_filters`)
    */
  def havingBuild(plan: StagePlan, f: StageJoinFilter): Boolean =
    def below(p: RuntimePlan): RuntimePlan =
      p match
        case Project(c, _, _) =>
          below(c)
        case other =>
          other
    below(plan.stages(f.build).plan) match
      case Filter(c, _, _) =>
        below(c).isInstanceOf[Aggregate]
      case _ =>
        false

  /** The build stage's estimated rows, as its plan reads them (exchange inputs unknown) */
  def buildRows(plan: StagePlan, f: StageJoinFilter): Double = Stats.rows(plan.stages(f.build).plan)

  /**
    * At most about how many rows the build stage writes: the most of its own scans' estimate and
    * its producer stages' bounds, as a join's rows are estimated by its probe source. A stage whose
    * rows `known` gives (a committed one) is bounded by them
    */
  def boundRows(plan: StagePlan, stage: Int, known: Int => Option[Double] = _ => None): Double =
    // The most of the stages read, each visited once
    val seen                     = mutable.Set.empty[Int]
    def boundOf(at: Int): Double =
      if !seen.add(at) then
        0.0
      else
        known(at).getOrElse {
          val s = plan.stages(at)
          s.inputs.map(i => boundOf(i.stage)).foldLeft(scanRows(s.plan))(math.max)
        }
    boundOf(stage)

  // The most rows of a scan of a table (not of an exchange) in `p`
  private def scanRows(p: RuntimePlan): Double =
    p match
      case Scan(_: ExchangeInput, _, _, _) =>
        0.0
      case s: Scan =>
        Stats.rows(s)
      case other =>
        other.children.map(scanRows).foldLeft(0.0)(math.max)

  /** How many times its build's estimated rows a probe stage reads to wait for a Bloom filter */
  val BloomProbeRatio: Double = 4.0

  /** [[BloomProbeRatio]] with `distributed_large_join_blooms` */
  val LargeBloomProbeRatio: Double = 2.0

  private def scanOf(p: RuntimePlan, column: Int): Option[Scan] =
    p match
      case s: Scan if s.columns.exists(_.id.value == column) =>
        Some(s)
      case other =>
        other.children.iterator.flatMap(scanOf(_, column)).nextOption()

  /** Up to which share of the probe column's range a build key range filters by */
  val MaxRangeShare: Double = 0.5

  private def listed(keys: KeyStats): Boolean = keys
    .keys
    .exists(ks => ks.isEmpty || ks.size < keys.max - keys.min + 1)

  /**
    * Probe stage `p` reading only the rows whose key (scan column `f.scanColumn`) is within `keys`:
    * a row filter over the scan, and a row-group filter on the scan when its source filters on the
    * column
    */
  def apply(p: QueryStage, f: StageJoinFilter, keys: KeyStats): QueryStage =
    // The probe's scan, under its own filters
    def scanOf(x: RuntimePlan): Option[Scan] =
      x match
        case s: Scan if s.columns.exists(_.id.value == f.scanColumn) =>
          Some(s)
        case Filter(child, _, _) =>
          scanOf(child)
        case _ =>
          None
    // The key filter goes above the scan's own filters, which stay fused into its reads
    def rewrite(x: RuntimePlan): RuntimePlan =
      scanOf(x) match
        case Some(s) =>
          val col = ColRef(
            f.scanColumn,
            f.ptype,
            s.columns.find(_.id.value == f.scanColumn).get.name
          )
          Filter(narrow(x), BExpr(condition(col, keys)))
        case None =>
          x.withChildren(x.children.map(rewrite))
    def narrow(x: RuntimePlan): RuntimePlan =
      x match
        case s @ Scan(source, cols, _, filter) =>
          val name      = s.sourceColumnName(cols.indexWhere(_.id.value == f.scanColumn))
          val rowGroups =
            if keys.isEmpty || !source.supportsFilter || !source.canFilterOn(name) then
              None
            else
              ScanFilters.range(name, f.ptype, value(keys.min, f.ptype), value(keys.max, f.ptype))
          s.copy(filter = rowGroups.map(r => filter.fold(r)(_ && r)).orElse(filter))
        case other =>
          other.withChildren(other.children.map(narrow))
    p.copy(plan = rewrite(p.plan))

  end apply

  // A key value as the engine holds it for the key's type: an Int for int32 and date
  private def value(v: Long, t: PType): Any =
    t match
      case PType.Int64 =>
        v
      case _ =>
        v.toInt

  // The keys as a list when they have gaps, or as their range, and in their Bloom filter
  private def condition(col: ColRef, keys: KeyStats): VExpr =
    keys.keys match
      case Some(ks) if listed(keys) =>
        InList(col, ks.map(value(_, col.ptype)).toSet, hasNullValue = false, negate = false)
      case _ =>
        val range = AndExpr(
          Compare(CmpOp.Ge, col, Const(value(keys.min, col.ptype), col.ptype)),
          Compare(CmpOp.Le, col, Const(value(keys.max, col.ptype), col.ptype))
        )
        bloomOf(keys)
          .filter(_ => !keys.isEmpty)
          .fold(range)(b => AndExpr(range, InKeyBloom(col, b)))

end JoinFilters

/**
  * Whether integer `child` may be a key of `bloom`: false for NULL, which no key of a join that
  * drops unmatched probe rows matches. Evaluates to true for every key the filter holds
  */
final case class InKeyBloom(child: VExpr, bloom: KeyBloom) extends VExpr:
  override def children: Seq[VExpr] = Seq(child)
  def ptype: PType                  = PType.Bool

  private def digest: Long =
    var h = bloom.words.length.toLong
    bloom.words.foreach(w => h = RowKeyFilter.mix(h ^ w))
    h

  private lazy val hash = digest

  def display: String = s"in_bloom(${child.display},${bloom.words.length},${hash})"
  def id: ExprId      = ExprId.of("in_bloom", ptype, (bloom.words.length, hash), Seq(child))

  def eval(b: Batch): Vec =
    val o = new Array[Boolean](b.size)
    child.eval(b) match
      case v: IntVec =>
        var i = 0
        while i < b.size do
          o(i) = (v.nulls == null || !v.nulls(i)) && bloom.mayContain(v.values(i).toLong)
          i += 1
      case v: LongVec =>
        var i = 0
        while i < b.size do
          o(i) = (v.nulls == null || !v.nulls(i)) && bloom.mayContain(v.values(i))
          i += 1
      case v =>
        var i = 0
        while i < b.size do
          o(i) =
            v.get(i) match
              case x: Int =>
                bloom.mayContain(x.toLong)
              case x: Long =>
                bloom.mayContain(x)
              case _ =>
                false
          i += 1
    BoolVec(o, null)

end InKeyBloom
