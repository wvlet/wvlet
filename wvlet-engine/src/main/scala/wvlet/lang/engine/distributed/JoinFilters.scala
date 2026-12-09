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
import wvlet.lang.engine.plan.ScanFilters
import wvlet.lang.engine.runtime.*
import wvlet.lang.engine.runtime.RuntimePlan.*
import wvlet.lang.engine.vector.*

/**
  * The integer join keys a build task wrote to its output column: their range, and their distinct
  * values when at most [[JoinFilters.MaxKeys]] (None: more). `min > max` when it wrote no key
  */
final case class KeyStats(min: Long, max: Long, keys: Option[IndexedSeq[Long]]):
  def isEmpty: Boolean = min > max

  /** The keys of both tasks */
  def merge(o: KeyStats): KeyStats = KeyStats(
    math.min(min, o.min),
    math.max(max, o.max),
    for
      a <- keys
      b <- o.keys
      u = (a ++ b).distinct
      if u.size <= JoinFilters.MaxKeys
    yield u
  )

object KeyStats:
  val empty: KeyStats = KeyStats(Long.MaxValue, Long.MinValue, Some(IndexedSeq.empty))

/**
  * Collects the [[KeyStats]] of column `position` of a task's output batches; None when a value is
  * not an integer (a key type the filters don't cover)
  */
final class KeyStatsCollector(position: Int):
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
    if keys != null then
      keys.update(x, ())
      if keys.size > JoinFilters.MaxKeys then
        keys = null

  def result: Option[KeyStats] =
    Option.when(!failed)(KeyStats(min, max, Option(keys).map(_.keysIterator.toIndexedSeq.sorted)))

end KeyStatsCollector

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
  def find(plan: StagePlan, maxBuildRows: Double): IndexedSeq[StageJoinFilter] =
    val found =
      for
        c      <- plan.stages
        j      <- joins(c.plan)
        filter <- filterOf(plan, c, j, maxBuildRows)
      yield filter
    // One filter per probe stage, from the first join that gives one
    found.groupBy(_.probe).values.map(_.head).toIndexedSeq.sortBy(_.probe)

  private def joins(p: RuntimePlan): Seq[Join] =
    p match
      case j: Join =>
        j +: p.children.flatMap(joins)
      case other =>
        other.children.flatMap(joins)

  private def filterOf(
      plan: StagePlan,
      c: QueryStage,
      j: Join,
      maxBuildRows: Double
  ): Option[StageJoinFilter] =
    for
      probeLeft <- Lowering.filteredProbe(j.kind, j.buildLeft)
      (probeSide, buildSide, probeKeys, buildKeys) =
        if probeLeft then
          (j.left, j.right, j.leftKeys, j.rightKeys)
        else
          (j.right, j.left, j.rightKeys, j.leftKeys)
      filter <- probeKeys
        .indices
        .iterator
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
        .nextOption()
    yield filter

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
    s == target || plan.stages(s).inputs.exists(in => dependsOn(plan, in.stage, target))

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
    keys.isEmpty || listed(keys) ||
      scanOf(p.plan, f.scanColumn)
        .flatMap(Stats.range(_, ColumnId(f.scanColumn)))
        .forall { (lo, hi) =>
          (keys.max.toDouble - keys.min + 1) <= MaxRangeShare * (hi.toDouble - lo + 1)
        }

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
    def rewrite(x: RuntimePlan): RuntimePlan =
      x match
        case s @ Scan(source, cols, _, filter) if cols.exists(_.id.value == f.scanColumn) =>
          val i         = cols.indexWhere(_.id.value == f.scanColumn)
          val col       = ColRef(f.scanColumn, f.ptype, cols(i).name)
          val name      = s.sourceColumnName(i)
          val rowGroups =
            if keys.isEmpty || !source.supportsFilter || !source.canFilterOn(name) then
              None
            else
              ScanFilters.range(name, f.ptype, value(keys.min, f.ptype), value(keys.max, f.ptype))
          val scan = s.copy(filter = rowGroups.map(r => filter.fold(r)(_ && r)).orElse(filter))
          Filter(scan, BExpr(condition(col, keys)))
        case other =>
          other.withChildren(other.children.map(rewrite))
    p.copy(plan = rewrite(p.plan))

  // A key value as the engine holds it for the key's type: an Int for int32 and date
  private def value(v: Long, t: PType): Any =
    t match
      case PType.Int64 =>
        v
      case _ =>
        v.toInt

  // The keys as a list when they have gaps, or as their range
  private def condition(col: ColRef, keys: KeyStats): VExpr =
    keys.keys match
      case Some(ks) if listed(keys) =>
        InList(col, ks.map(value(_, col.ptype)).toSet, hasNullValue = false, negate = false)
      case _ =>
        AndExpr(
          Compare(CmpOp.Ge, col, Const(value(keys.min, col.ptype), col.ptype)),
          Compare(CmpOp.Le, col, Const(value(keys.max, col.ptype), col.ptype))
        )

end JoinFilters
