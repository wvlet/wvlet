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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.lstore.JsonRecord
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.lstore.LogBranch
import wvlet.lang.lstore.LogBranches
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogRelation
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONDouble
import wvlet.uni.json.JSON.JSONLong
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.log.LogSupport

import java.nio.charset.StandardCharsets
import scala.util.chaining.*

/**
  * How long versions stay readable: every version committed within the last `days`, and at least
  * the last `versions` versions. Versions older than both expire, and their files are deleted. The
  * latest drop of each table name stays restorable for `droppedDays` after the drop, whatever
  * `days` and `versions` keep; 0 turns that off. A table's or workspace's own `days` may be
  * infinite (`retention.days = inf`), keeping every version
  */
case class RetentionPolicy(days: Double = 7.0, versions: Int = 1, droppedDays: Double = 7.0):
  require(days >= 0, s"retention days must not be negative: ${days}")
  require(versions >= 1, s"retention must keep at least one version: ${versions}")
  require(droppedDays >= 0, s"retention dropped_days must not be negative: ${droppedDays}")

  def withDays(d: Double): RetentionPolicy        = copy(days = d)
  def withVersions(v: Int): RetentionPolicy       = copy(versions = v)
  def withDroppedDays(d: Double): RetentionPolicy = copy(droppedDays = d)
  private[lstore] def windowMillis: Long          = RetentionPolicy.millisOf(days)
  private[lstore] def droppedWindowMillis: Long   = RetentionPolicy.millisOf(droppedDays)
  // Dropped days print only when not the default, so older descriptions stay the same
  override def toString: String =
    val dropped =
      if droppedDays == RetentionPolicy().droppedDays then
        ""
      else
        s", ${RetentionPolicy.daysText(droppedDays)} dropped days"
    s"${RetentionPolicy.daysText(days)} days, ${versions} versions${dropped}"

  private[lstore] def toJSON: JSONObject = JSONObject(
    Seq(
      "days"         -> JSONDouble(days),
      "versions"     -> JSONLong(versions),
      "dropped_days" -> JSONDouble(droppedDays)
    )
  )

object RetentionPolicy:
  // Saturates at Long.MaxValue: infinite days keep every version
  private def millisOf(days: Double): Long = (days * 24 * 3600 * 1000).toLong

  /** `time + window`, saturating at Long.MaxValue (never), as an infinite window gives */
  private[lstore] def plus(time: Long, window: Long): Long =
    if window > Long.MaxValue - time then
      Long.MaxValue
    else
      time + window

  /** `inf`, the spelling of infinite days in properties, arguments, and output */
  val Forever = "inf"

  /** Days as a property or argument gives them: a number, or `inf` (also `infinity`) */
  def parseDays(s: String): Option[Double] =
    s.trim.toLowerCase match
      case "inf" | "infinity" | "+inf" | "+infinity" =>
        Some(Double.PositiveInfinity)
      case other =>
        other.toDoubleOption.filterNot(_.isNaN)

  /** Whole days print without a fraction, the same on the JVM and Scala.js; infinite ones as inf */
  def daysText(days: Double): String =
    if days.isPosInfinity then
      Forever
    else if days == days.floor && days < Long.MaxValue then
      days.toLong.toString
    else
      days.toString

  /** Table properties that override the database's policy for one table */
  val DaysProperty     = "retention.days"
  val VersionsProperty = "retention.versions"

  // A property that isn't a valid value leaves the database's in force
  private[lstore] def daysOf(property: String): Option[Double]  = parseDays(property).filter(_ >= 0)
  private[lstore] def versionsOf(property: String): Option[Int] = property
    .toIntOption
    .filter(_ >= 1)

  /** The policy of a table with `properties`, None when it doesn't override the database's */
  def ofTable(properties: Map[String, String], base: RetentionPolicy): Option[RetentionPolicy] =
    if !properties.contains(DaysProperty) && !properties.contains(VersionsProperty) then
      None
    else
      Some(
        RetentionPolicy(
          properties.get(DaysProperty).flatMap(daysOf).getOrElse(base.days),
          properties.get(VersionsProperty).flatMap(versionsOf).getOrElse(base.versions),
          base.droppedDays
        )
      )

end RetentionPolicy

/**
  * The oldest retained version of a branch: `floor` for the whole catalog, and per table where a
  * table's policy gives another one. Reads below a table's floor fail with `VERSION_EXPIRED`.
  * `retiredBytes` and `retiredFiles` are the branch's retired data file bytes and files at the head
  * the latest expiry pass covered (0 before one records them), from which writes count toward the
  * next pass
  */
case class BranchFloor(
    floor: Long = 0L,
    tables: Map[LogId, Long] = Map.empty,
    retiredBytes: Long = 0L,
    retiredFiles: Long = 0L
):
  def of(table: LogId): Long = tables.getOrElse(table, floor)

  /** These floors, with those after version `seq` at it */
  def atMost(seq: Long): BranchFloor =
    val f = floor.min(seq)
    copy(floor = f, tables = tables.view.mapValues(_.min(seq)).filter(_._2 != f).toMap)

  /** The later floor of each table: floors never move back */
  def merge(other: BranchFloor): BranchFloor =
    val f    = floor.max(other.floor)
    val keys = tables.keySet ++ other.tables.keySet
    BranchFloor(
      f,
      keys.map(k => k -> of(k).max(other.of(k))).filter(_._2 != f).toMap,
      retiredBytes.max(other.retiredBytes),
      retiredFiles.max(other.retiredFiles)
    )

/**
  * The retention policy of a database and the floor of each branch, by branch id. Stored as
  * `retention/<n>.json`, written put-if-absent with the next `n`, so the latest record replaces the
  * previous one atomically on any storage
  */
case class RetentionRecord(
    policy: RetentionPolicy = RetentionPolicy(),
    branches: Map[String, BranchFloor] = Map.empty
):
  def floorOf(key: String): BranchFloor = branches.getOrElse(key, BranchFloor())

  /**
    * The floor of `branch`, whose ancestors are in `listed` by id. A branch without one yet starts
    * with its parent's up to its fork, as its creator checked and will record (`Reuse.lean`,
    * `new_branch_floor`)
    */
  private[lstore] def floorOf(branch: LogBranch, listed: Map[String, LogBranch]): BranchFloor =
    branches.getOrElse(
      branch.id, {
        val parent =
          listed
            .get(branch.parentId)
            .filter(_.id != branch.id)
            .fold(floorOf(branch.parentId))(floorOf(_, listed))
        parent.atMost(branch.forkSeq).copy(retiredBytes = 0L, retiredFiles = 0L)
      }
    )

  def merge(other: RetentionRecord): RetentionRecord = RetentionRecord(
    other.policy,
    (branches.keySet ++ other.branches.keySet)
      .map(k => k -> floorOf(k).merge(other.floorOf(k)))
      .toMap
  )

  def encode: Array[Byte] = encode(None)

  /**
    * The record's bytes; with `tag`, the path of the subscription record whose creation put it,
    * which makes them that writer's own ([[RetentionRecord.putTagged]]). Readers ignore the tag
    */
  def encode(tag: Option[String]): Array[Byte] =
    val json = JSONObject(
      Seq(
        "policy"   -> policy.toJSON,
        "branches" ->
          JSONObject(
            branches
              .toSeq
              .sortBy(_._1)
              .map { (k, b) =>
                k ->
                  JSONObject(
                    Seq(
                      "floor"  -> JSONLong(b.floor),
                      "tables" ->
                        JSONArray(
                          b.tables
                            .toSeq
                            .sortBy(_._1)
                            .map((t, f) =>
                              JSONArray(IndexedSeq(JSONString(t.toString), JSONLong(f)))
                            )
                            .toIndexedSeq
                        ),
                      "retired_bytes" -> JSONLong(b.retiredBytes),
                      "retired_files" -> JSONLong(b.retiredFiles)
                    )
                  )
              }
          )
      ) ++ tag.map(t => "subscription" -> JSONString(t))
    )
    json.toJSON.getBytes(StandardCharsets.UTF_8)

  end encode

end RetentionRecord

object RetentionRecord:
  val folder = "retention/"

  def path(n: Long): String = f"${folder}${n}%020d.json"

  /**
    * The hint naming the number of a record a writer put, so readers find the latest without
    * listing
    */
  val hintPath = s"${folder}latest"

  /** The record number `retention/latest` names, or None when it is missing or unreadable */
  def hint(storage: LogStorage): Option[Long] = LogStorage
    .readNumber(storage, hintPath)
    .filter(_ > 0)

  // A plain put, so racing writers may leave an older number: readers read on from it
  private[lstore] def putHint(storage: LogStorage, n: Long): Unit =
    try
      LogStorage.putNumber(storage, hintPath, n)
    catch
      case _: java.io.IOException =>
      // Readers that find no usable hint list `retention/`

  /**
    * Puts record 1 with the default policy and no floors, and the hint naming it, at a database's
    * creation, so its readers never list `retention/`
    */
  def create(storage: LogStorage): Unit =
    if storage.putOwnIfAbsent(path(1), RetentionRecord().encode) then
      putHint(storage, 1)

  /** The number of the record at `path`; None for the hint */
  private[lstore] def numberOf(path: String): Option[Long] =
    path.stripPrefix(folder).stripSuffix(".json").toLongOption

  /**
    * The latest record and its number; the default policy and no floors when there is none. From
    * `known`, a record read before, it reads `n + 1`, `n + 2`, ... until one is missing, without
    * listing: records are never replaced and each is written at the number after the latest
    */
  def latest(
      storage: LogStorage,
      known: Option[(Long, RetentionRecord)] = None
  ): (Long, RetentionRecord) =
    known match
      case None =>
        // Records from the hinted one are dense, since each is put at the number after the latest
        val hinted = hint(storage).flatMap(n => storage.read(path(n)).map(b => (n, decode(b))))
        probe(storage, hinted.getOrElse(listed(storage)))
      case Some(k) =>
        val found = probe(storage, k)
        // Garbage collection removes a record once a newer one is past the grace period: when `n`
        // itself is gone, the records after it may be too, so list again
        if found._1 == k._1 && k._1 > 0 && storage.read(path(k._1)).isEmpty then
          probe(storage, listed(storage))
        else
          found

  // The latest record at or after `from`, reading the numbers after it until one is missing
  private def probe(storage: LogStorage, from: (Long, RetentionRecord)): (Long, RetentionRecord) =
    var current = from
    var next    = storage.read(path(current._1 + 1))
    while next.isDefined do
      current = (current._1 + 1, decode(next.get))
      next = storage.read(path(current._1 + 1))
    current

  // The latest record by listing
  private def listed(storage: LogStorage): (Long, RetentionRecord) = latestOf(
    storage,
    storage.list(folder, limit = Int.MaxValue)
  )

  /** [[latest]] from `paths`, a listing of the records' folder */
  def latestOf(storage: LogStorage, paths: Seq[String]): (Long, RetentionRecord) =
    paths.flatMap(p => numberOf(p).map(_ -> p)).maxByOption(_._1) match
      case None =>
        (0L, RetentionRecord())
      case Some((n, p)) =>
        storage.read(p) match
          case Some(bytes) =>
            (n, decode(bytes))
          case None =>
            // Removed since the listing
            listed(storage)

  /**
    * Writes the record `f` makes from the latest one, merged so no floor moves back, retrying when
    * another process wrote a record first. Returns the written record. Older records stay: a writer
    * that read a stale latest number could otherwise re-create a removed slot below the latest
    * record, and its floors would never be read
    */
  def update(storage: LogStorage, known: Option[(Long, RetentionRecord)] = None)(
      f: RetentionRecord => RetentionRecord
  ): RetentionRecord =
    var written: Option[RetentionRecord] = None
    var read                             = known
    while written.isEmpty do
      val (n, current) = read.getOrElse(latest(storage))
      read = None
      val next = current.merge(f(current))
      // Another writer's equal bytes are an equal record, so finding them is success too
      if storage.putOwnIfAbsent(path(n + 1), next.encode) then
        putHint(storage, n + 1)
        written = Some(next)
    written.get

  /**
    * Puts record `n` as `record` tagged with `tag`, a subscription record's path, so no other
    * writer's record has its bytes: true when it landed. A subscription's creation puts it to order
    * itself against expiry passes, which read the subscriptions before their own put
    * ([[LogSubscriptions.create]])
    */
  private[lstore] def putTagged(
      storage: LogStorage,
      n: Long,
      record: RetentionRecord,
      tag: String
  ): Boolean =
    val landed = storage.putOwnIfAbsent(path(n), record.encode(Some(tag)))
    if landed then
      putHint(storage, n)
    landed

  def decode(bytes: Array[Byte]): RetentionRecord =
    def invalid = StatusCode
      .UNSUPPORTED_LOG_FORMAT
      .newException(s"Invalid retention record: ${String(bytes, StandardCharsets.UTF_8)}")
    def obj(v: JSONValue): Map[String, JSONValue] =
      v match
        case JSONObject(e) =>
          e.toMap
        case _ =>
          throw invalid
    def num(v: JSONValue): Double =
      v match
        case JSONLong(x) =>
          x.toDouble
        case JSONDouble(x) =>
          x
        case _ =>
          throw invalid
    def id(s: String): LogId = LogId.parse(s).getOrElse(throw invalid)
    val m                    = obj(JsonRecord.parse("retention record", bytes))
    val p                    = obj(m.getOrElse("policy", throw invalid))
    def limit(k: String)     = num(p.getOrElse(k, throw invalid))
    val policy               =
      try
        RetentionPolicy(limit("days"), limit("versions").toInt, limit("dropped_days"))
      catch
        case _: IllegalArgumentException =>
          throw invalid
    val branches = obj(m.getOrElse("branches", throw invalid)).map { (k, v) =>
      val b                 = obj(v)
      def number(k: String) = num(b.getOrElse(k, throw invalid)).toLong
      val tables            =
        b.get("tables") match
          case Some(JSONArray(rows)) =>
            rows
              .map {
                case JSONArray(IndexedSeq(JSONString(t), f)) =>
                  id(t) -> num(f).toLong
                case _ =>
                  throw invalid
              }
              .toMap
          case _ =>
            throw invalid
      k -> BranchFloor(number("floor"), tables, number("retired_bytes"), number("retired_files"))
    }
    RetentionRecord(policy, branches)

  end decode

end RetentionRecord

/**
  * The outcome of an expiry pass of one table: versions that became unreadable, and the files and
  * bytes deleted
  */
case class TableExpiry(table: String, versions: Int, files: Int, bytes: Long)

/**
  * The outcome of an expiry pass: the new floor of the branch, per-table results, deleted sets, and
  * the garbage removed after them. `unusableBranches` were left by a creation that never finished
  * after their fork had expired
  */
case class Expiry(
    floor: Long,
    tables: Seq[TableExpiry],
    partitionSets: Int,
    orphans: Orphans = Orphans(),
    logBatches: Int = 0,
    unusableBranches: Seq[String] = Nil
):
  def files: Int  = tables.map(_.files).sum
  def bytes: Long = tables.map(_.bytes).sum

  /**
    * `{"floor": 12, "tables": [...], "partition_sets": 1, "orphan_files": 2, ...}`, the content of
    * `call expire()`
    */
  def toJSON: String =
    JSONObject(
      Seq(
        "floor"  -> JSONLong(floor),
        "tables" ->
          JSONArray(
            tables
              .map(t =>
                JSONObject(
                  Seq(
                    "table"    -> JSONString(t.table),
                    "versions" -> JSONLong(t.versions),
                    "files"    -> JSONLong(t.files),
                    "bytes"    -> JSONLong(t.bytes)
                  )
                )
              )
              .toIndexedSeq
          ),
        "partition_sets"      -> JSONLong(partitionSets),
        "log_batches_deleted" -> JSONLong(logBatches)
      ) ++
        Option.when(unusableBranches.nonEmpty)(
          "unusable_branches" -> JSONArray(unusableBranches.map(JSONString(_)).toIndexedSeq)
        ) ++ orphans.fields
    ).toJSON

end Expiry

/**
  * File expiry over every branch of a database (`WvletFormal/LogCatalog/Expiry.lean`). A branch
  * retains each version at or above its floor and each named snapshot's version; a file is kept
  * when a retained version of any branch reads it or an Iceberg export names it (a pin by path,
  * `export_keeps`), and a partition set when a retained version holds its pointer live. Expiry is
  * not a commit and changes no read at a retained version.
  */
object CatalogExpiry extends LogSupport:

  /** A file or partition set some version of the log references */
  private[lstore] case class Ref(path: String, table: LogId, bytes: Long, isSet: Boolean)

  /**
    * A dropped table or workspace: its id, name, schema, and properties as of its drop, and the
    * version and time of its drop
    */
  case class Dropped(
      id: LogId,
      name: String,
      schema: Option[LogId],
      properties: Map[String, String],
      seq: Long,
      timeMillis: Long,
      workspace: Boolean
  ):
    /**
      * The key a drop protects: its schema and name ignoring case, shared by tables and workspaces
      */
    def nameKey: (Option[LogId], String) = (schema, name.toLowerCase)

  /** The time of each version of `c` up to `head`, in version order */
  private[lstore] def timesOf(c: LogCatalog, head: Long): Seq[(Long, Long)] = CatalogView(
    c.relations,
    head
  ).commits.map(_._2).toSeq.groupMapReduce(_.seq)(_.timeMillis)(_ max _).toSeq.sortBy(_._1)

  /**
    * The tables and workspaces of branch `c` dropped at or before `head` and not restored since, by
    * drop
    */
  def dropped(c: LogCatalog, head: Long): Seq[Dropped] = dropped(c, head, timesOf(c, head).toMap)

  /** [[dropped]], with the `times` of the versions already read */
  private[lstore] def dropped(c: LogCatalog, head: Long, times: Map[Long, Long]): Seq[Dropped] =
    val relations = c.relations
    def dropsOf[R](
        relation: LogRelation[LogId, R],
        workspace: Boolean
    )(name: R => String, schema: R => Option[LogId], properties: R => Map[String, String]) =
      relation
        .entries
        .flatMap { (id, versions) =>
          versions
            .filter(_.addedSeq <= head)
            .lastOption
            .filter(v => v.removedSeq <= head)
            .map(v =>
              Dropped(
                id,
                name(v.row),
                schema(v.row),
                properties(v.row),
                v.removedSeq,
                times.getOrElse(v.removedSeq, 0L),
                workspace
              )
            )
        }
    val tables     = dropsOf(relations.tables, false)(_.name, _.schema, _.properties)
    val workspaces = dropsOf(relations.workspaces, true)(_.name, _.schema, _.properties)
    (tables ++ workspaces).toSeq.sortBy(d => (d.seq, d.id))

  end dropped

  /**
    * The dropped tables and workspaces `policy` protects at time `now`: the latest drop of each
    * name of a schema (by schema id, the name ignoring case, which tables and workspaces share),
    * while it is younger than `dropped_days` (`Expiry.protectedDrops`)
    */
  def protectedDrops(drops: Seq[Dropped], policy: RetentionPolicy, now: Long): Seq[Dropped] = drops
    .groupBy(_.nameKey)
    .values
    .map(_.maxBy(d => (d.seq, d.id)))
    .filter(d => now < RetentionPolicy.plus(d.timeMillis, policy.droppedWindowMillis))
    .toSeq
    .sortBy(d => (d.seq, d.id))

  /**
    * The floor `policy` gives branch `c` up to version `head` at time `now`, never below `prev`. A
    * protected dropped table's floor stays at most the version before its drop
    * (`Expiry.dropFloor`), and the floor of a table a pinned subscription follows at most its
    * cursor (`Subscriptions.capFloor`). Merge bases pin workspaces the same way
    * ([[LogMerges.pins]])
    */
  def floorOf(
      c: LogCatalog,
      policy: RetentionPolicy,
      prev: BranchFloor,
      now: Long,
      head: Long,
      pins: Seq[SubscriptionRecord] = Nil
  ): BranchFloor =
    val relations                           = c.relations
    val times                               = timesOf(c, head)
    def timeFloor(p: RetentionPolicy): Long = times
      .collectFirst {
        case (seq, t) if t >= now - p.windowMillis =>
          seq
      }
      .getOrElse(head + 1)
    def capOf(id: Option[LogId]): Long = pins
      .filter(s => s.tables.isEmpty || id.exists(s.tables.contains))
      .map(_.version)
      .minOption
      .getOrElse(Long.MaxValue)
    val db = prev
      .floor
      .max(timeFloor(policy).min(head - policy.versions + 1).max(0L).min(capOf(None)))
    // A table's or workspace's own policy counts its own versions: each seq at which it changed
    val own = (
      relations.tables.entries.map((id, vs) => id -> vs.last.row.properties) ++
        relations.workspaces.entries.map((id, vs) => id -> vs.last.row.properties)
    ).flatMap((id, ps) => RetentionPolicy.ofTable(ps, policy).map(id -> _)).toMap
    val (forever, limited) = own.partition(_._2.days.isPosInfinity)
    val kth                = relations.kthLastChanges(limited.view.mapValues(_.versions).toMap)
    // Kept forever: every version from its first change, so the log before it can go
    val first      = relations.firstChanges(forever.keys.toSeq)
    val overridden =
      forever.map((id, _) => id -> first.getOrElse(id, 0L)) ++
        limited.map((id, p) => id -> timeFloor(p).min(kth.getOrElse(id, 0L)))
    val protect =
      protectedDrops(dropped(c, head, times.toMap), policy, now)
        .map(d => d.id -> (overridden.getOrElse(d.id, db) min (d.seq - 1)))
        .toMap
    val tables =
      (prev.tables.keySet ++ overridden.keySet ++ protect.keySet ++ pins.flatMap(_.tables))
        .map(id =>
          id ->
            prev
              .of(id)
              .max(protect.getOrElse(id, overridden.getOrElse(id, db)).min(capOf(Some(id))))
        )
        .filter(_._2 != db)
        .toMap
    BranchFloor(db, tables)

  end floorOf

  // Every file and partition set that `view` reads for table `id`
  private def foreachRead(view: CatalogView, id: LogId, setPaths: Map[LogId, String])(
      onSet: String => Unit,
      onFile: DataFile => Unit
  ): Unit =
    if view.table(id).isDefined then
      view.files(id).foreach((_, p) => onFile(p.file))
      view.deleteFiles(id).foreach((_, p) => onFile(p.file))
      view.liveSets(id).foreach(p => setPaths.get(p).foreach(onSet))

  /**
    * Paths of the files and partition sets a retained version of branch `c` up to `head` reads,
    * plus every one added after the floor. Partition sets are read from `source`
    */
  def kept(
      c: LogCatalog,
      floor: BranchFloor,
      head: Long,
      source: Option[PartitionSetSource] = None
  ): Set[String] =
    val out = Set.newBuilder[String]
    foreachKept(c, floor, head, source)(out += _, out += _.path)
    out.result()

  /** Calls `onSet` with the path of each partition set of [[kept]], and `onFile` with each file */
  def foreachKept(
      c: LogCatalog,
      floor: BranchFloor,
      head: Long,
      source: Option[PartitionSetSource] = None
  )(onSet: String => Unit, onFile: DataFile => Unit): Unit =
    val relations = c.relations
    val sets      = source.getOrElse(relations.setSource)
    // Versions up to `head`, which are applied
    def viewAt(seq: Long) = CatalogView(relations, seq, sets)
    val setPaths          =
      relations.partitionSets.entries.map((k, vs) => k._2 -> vs.last.row.set.path).toMap
    def readAt(view: CatalogView, id: LogId): Unit = foreachRead(view, id, setPaths)(onSet, onFile)
    relations
      .tables
      .entries
      .foreach { (id, versions) =>
        val ft = floor.of(id).min(head)
        if versions.exists(_.removedSeq > ft) then
          // What a read at the floor sees, inherited files included
          readAt(viewAt(ft), id)
          // What a read sees where the table becomes visible after the floor: a clone's files
          // inherited from its parent's past, and a restore's, which it re-adds without a file op
          versions
            .zip(None +: versions.map(Some(_)))
            .filter((v, prev) =>
              v.addedSeq > ft && v.addedSeq <= head && prev.forall(_.removedSeq < v.addedSeq)
            )
            .foreach((v, _) => readAt(viewAt(v.addedSeq), id))
          // Every file and partition set added after the floor
          relations.foreachFile(Some(id), after = ft, sets)((_, _, v) =>
            if v.addedSeq > ft then
              onFile(v.row.file)
          )
          relations
            .partitionSets
            .entriesFrom((id, LogId.min))
            .takeWhile(_._1._1 == id)
            .foreach { (_, vs) =>
              vs.filter(_.addedSeq > ft)
                .foreach { v =>
                  onSet(v.row.set.path)
                  sets.rows(v.row, Nil).foreach((_, p) => onFile(p.file))
                }
            }
      }
    // Named snapshots pin their versions
    c.at(head)
      .snapshots
      .foreach { (_, s) =>
        val view = viewAt(s.seq)
        s.table match
          case Some(id) =>
            readAt(view, id)
          case None =>
            view.tables.foreach((id, _) => readAt(view, id))
      }
  end foreachKept

  // The paths among `paths` that storage holds, listing each folder once
  private[lstore] def present(storage: LogStorage, paths: Iterable[String]): Set[String] =
    paths
      .map(p => p.substring(0, p.lastIndexOf('/') + 1))
      .toSeq
      .distinct
      .toIndexedSeq
      .pipe(folders =>
        LogCatalog.parallelCalls(folders.size)(i => storage.list(folders(i), limit = Int.MaxValue))
      )
      .flatten
      .toSet

  /**
    * The paths of the files outside the database that table `id`, or a table it is a clone of, had
    * at any version the log still tells of
    */
  private[lstore] def externalPaths(c: LogCatalog, id: LogId): Set[String] =
    val relations = c.relations
    val head      = c.head
    val family    =
      Iterator
        .iterate(Option(id))(
          _.flatMap(t => relations.tables.versions(t).flatMap(_.row.parent).headOption)
        )
        .takeWhile(_.isDefined)
        .flatten
        .toSeq
    val out  = Set.newBuilder[String]
    val sets = PassPartitionSets(relations.setSource)
    family.foreach { t =>
      relations.foreachFile(Some(t), source = sets)((_, _, v) =>
        if v.row.file.isExternal then
          out += v.row.file.path
      )
      val own =
        relations
          .partitionSets
          .entriesFrom((t, LogId.min))
          .takeWhile(_._1._1 == t)
          .flatMap(_._2.filter(_.addedSeq <= head).map(_.row))
          .toSeq
      val stored = present(c.database, own.map(_.set.path))
      own
        .filter(e => stored.contains(e.set.path))
        .foreach(e =>
          sets
            .rows(e, Nil)
            .foreach((_, p) =>
              if p.file.isExternal then
                out += p.file.path
            )
        )
    }
    out.result()

  end externalPaths

  // Every file and partition set the log of branch `c` up to `head` references, by path. Commits
  // applied after `head` are left out: `kept` didn't see them. Reads the partition sets into
  // `pass`, in parallel, but for those at the paths `skipped`, which it leaves out with their files.
  // Files outside the database are left out: no pass deletes one (`ExpirySkip.lean`)
  private[lstore] def referenced(
      c: LogCatalog,
      head: Long,
      pass: PassPartitionSets,
      skipped: Set[String] = Set.empty
  ): Map[String, Ref] =
    val relations = c.relations
    val out       = collection.mutable.LinkedHashMap.empty[String, Ref]
    val sets      =
      relations
        .partitionSets
        .entries
        .flatMap((k, vs) => vs.filter(_.addedSeq <= head).map(k._1 -> _.row))
        .filterNot((_, e) => skipped.contains(e.set.path))
        .toSeq
    // A partition set an earlier pass deleted names data files that pass deleted too
    val stored = present(c.database, sets.map(_._2.set.path))
    val held   = sets.filter((_, e) => stored.contains(e.set.path))
    pass.load(
      held.map(_._2),
      relations
        .root
        .filter(_.columnar)
        .toSeq
        .flatMap(_.sets)
        .map(_.set)
        .filterNot(s => skipped.contains(s.path))
    )
    relations.foreachFile(source = pass.without(skipped))((t, _, v) =>
      if v.addedSeq <= head && !v.row.file.isExternal then
        out(v.row.file.path) = Ref(v.row.file.path, t, v.row.file.bytes, false)
    )
    held.foreach { (t, e) =>
      out(e.set.path) = Ref(e.set.path, t, 0L, true)
      pass
        .rows(e, Nil)
        .foreach((_, p) =>
          if !p.file.isExternal then
            out(p.file.path) = Ref(p.file.path, t, p.file.bytes, false)
        )
    }
    out.toMap

  end referenced

  /**
    * The floor `policy` gives each of `branches` (with the head it is read at) at `now`, keyed by
    * its id
    */
  private[lstore] def floorsOf(
      branches: Seq[(LogCatalog, Long)],
      policy: RetentionPolicy,
      current: RetentionRecord,
      now: Long,
      pins: (LogCatalog, Long) => Seq[SubscriptionRecord]
  ): Map[String, BranchFloor] =
    val listed = branches.flatMap(_._1.branchInfo).map(b => b.id -> b).toMap
    branches
      .map { (b, h) =>
        val key  = b.branchId
        val prev = b.branchInfo.fold(current.floorOf(key))(current.floorOf(_, listed))
        key ->
          floorOf(b, policy, prev, now, h, pins(b, h)).copy(
            retiredBytes = b.retiredBytes,
            retiredFiles = b.retiredFiles
          )
      }
      .toMap

  /** The branches of the database of `c`, `main` first, each caught up */
  private[lstore] def branchesOf(c: LogCatalog): Seq[LogCatalog] = branchesOf(c, c.branches)

  /**
    * The catalogs of `main` and of the branches in `listed`, a listing of the database's, but for
    * those left by a creation that never finished
    */
  private[lstore] def branchesOf(c: LogCatalog, listed: Seq[LogBranch]): Seq[LogCatalog] =
    openBranches(c, listed)._1

  /**
    * [[branchesOf]] for the branches of `listed` that `which` takes, and those it leaves out
    * ([[LogCatalog.isLeftover]])
    */
  private[lstore] def openBranches(
      c: LogCatalog,
      listed: Seq[LogBranch],
      which: LogBranch => Boolean = _ => true
  ): (Seq[LogCatalog], Seq[LogBranch]) =
    val main               = c.onBranch(LogBranches.Main)
    val (leftover, opened) = listed
      .filter(which)
      .partitionMap { b =>
        try
          Right(main.onBranch(b.name, listed))
        catch
          case e: WvletLangException
              if (
                e.statusCode == StatusCode.CORRUPTED_LOG_RECORD ||
                  e.statusCode == StatusCode.UNEXPECTED_STATE
              ) && main.isLeftover(b) =>
            Left(b)
      }
    (main +: opened, leftover)

  /** Runs `a` and `b`, independent storage reads, at the same time */
  private[lstore] def both[A, B](a: => A, b: => B): (A, B) =
    val r =
      LogCatalog.parallelCalls(2) {
        case 0 =>
          Left(a)
        case _ =>
          Right(b)
      }
    (r(0).left.toOption.get, r(1).toOption.get)

  /**
    * Advances the floors of every branch of the database of `c` by `policy` (the recorded one when
    * None) at time `now`, then deletes the files and partition sets no retained version of any
    * branch reads, truncates each branch's log below the new floors ([[CatalogTruncation]]), then
    * deletes the garbage older than the grace period ([[CatalogOrphans]]). The result is that of
    * branch `c`, counting files and log batches deleted from every branch
    */
  def expire(
      c: LogCatalog,
      policy: Option[RetentionPolicy] = None,
      now: Long = System.currentTimeMillis()
  ): Expiry =
    val sets               = PassPartitionSets(c.relations.setSource)
    val last               = PassRecord.read(c.database, now)
    val (e, record, held_) = expireFiles(c, policy, now, sets, last)
    held_ match
      case None =>
        // The versions an unreadable changeset names aren't known, so nothing expires until the
        // changeset commits or is discarded here, after the grace period
        e.copy(orphans = CatalogOrphans.remove(c, now, CatalogOrphans.DefaultGraceMillis))
      case Some((held, read)) =>
        // Before the log is truncated, which may leave only this record of them
        last
          .filter(r => r.held != held || !read.subsetOf(r.branches))
          .foreach(r => PassRecord.write(c.database, r.withHeld(r.held ++ held).withBranches(read)))
        val checks          = SetChecks(c.database, last.fold(Map.empty)(_.sets), sets)
        val batches         = CatalogTruncation.truncate(c, record, now, checks = Some(checks))
        val (orphans, done) = CatalogOrphans.removeSince(
          c,
          now,
          CatalogOrphans.DefaultGraceMillis,
          sets,
          last
        )
        PassRecord.write(
          c.database,
          done
            .withFullMillis(last.fold(now)(_.fullMillis))
            .withSets(checks.result)
            .withHeld(held)
            .withBranches(read)
        )
        e.copy(logBatches = batches, orphans = orphans)

  end expire

  private def expireFiles(
      c: LogCatalog,
      policy: Option[RetentionPolicy],
      now: Long,
      sets: PassPartitionSets,
      last: Option[PassRecord]
  ): (Expiry, RetentionRecord, Option[(Set[String], Set[String])]) =
    val storage          = c.database
    val (listed, latest) = both(
      LogBranches.list(storage, LogCatalog.parallelCalls),
      RetentionRecord.latest(storage)
    )
    // Each branch's version this pass covers; later commits keep all their files
    val (opened, leftover) = openBranches(c, listed)
    val branches           = opened.map(b => b -> b.head)
    val before             = latest._2
    // Their floors aren't recorded, which tells them from branches whose creation finished
    val unfinished = opened
      .filter(b => b.branchInfo.exists(i => !before.branches.contains(i.id)))
      .filter(ExpiredSets(_).isLeftover)
    // Record the floors before deleting, so no read starts below them. The subscriptions are read
    // after the latest record and before the next one is put: a subscription created after this
    // read puts that record first (LogSubscriptions.create), so the put fails and reads them again
    var subscriptions = Map.empty[String, Seq[(Long, SubscriptionRecord)]]
    var previous      = before
    val mergeBases    = LogMerges.pins(branches, now)
    val record        =
      RetentionRecord.update(storage, Some(latest)) { current =>
        val p = policy.getOrElse(current.policy)
        previous = current
        subscriptions = LogSubscriptions.byBranch(storage)
        val pins   = pinsOf(subscriptions, now)
        val merges = StagedMerges.pins(storage, branches, now)
        RetentionRecord(
          p,
          floorsOf(
            branches,
            p,
            current,
            now,
            (b, h) =>
              pins(b, h) ++ mergeBases.getOrElse(b.branchId, Nil) ++
                merges.getOrElse(b.branchId, Nil)
          ) -- unfinished.map(_.branchId)
        )
      }
    markStale(branches, subscriptions, now)
    // What names an old version pins it before it checks that the version is retained, so of the
    // check and these reads, one sees the other (`Reuse.lean`). In this order: a changeset goes
    // from `staging/` only after its commit, which the heads read next then show
    val reused  = StagedChanges.reused(storage)
    val current = withNewBranches(c, branches, previous, record)
    // An export pins its files the same way (IcebergExport.write)
    val held_ =
      IcebergExport.exportedPaths(storage, current.map(b => IcebergExport.scopeOf(b.catalog))) ++
        reusedPaths(current, reused.getOrElse(Nil), sets)
    // Files that only an export or a dropped branch still named when the last pass ended
    val ids              = current.map(_.catalog.branchId).toSet
    val isSettled        = last.exists(r => r.held.subsetOf(held_) && r.branches.subsetOf(ids))
    val scope            = ExpiryScope(current, sets, readAbsorbed = !isSettled)
    val (unread, pinned) =
      if reused.isDefined then
        scope.gone(held_)
      else
        (Map.empty[String, Ref], Set.empty[String])
    // Data files before partition sets, so an interrupted pass leaves no unlisted data file
    val gone = unread.values.toSeq.sortBy(r => (r.isSet, r.path))
    // Files an earlier pass deleted are not counted again
    val stored            = present(storage, gone.map(_.path))
    val deleted           = gone.filter(r => stored.contains(r.path))
    val (goneSets, files) = deleted.partition(_.isSet)
    storage.deleteAll(files.map(_.path))
    storage.deleteAll(goneSets.map(_.path))
    val prev    = before.floorOf(c.branchId)
    val now_    = record.floorOf(c.branchId)
    val names   = c.relations.tables.entries.map((id, vs) => id -> vs.last.row.name).toMap
    val byTable = files.groupBy(_.table)
    val changed = c.relations.changeCounts(prev.of, now_.of)
    val tables  = (names.keySet ++ byTable.keySet)
      .toSeq
      .sorted
      .flatMap { id =>
        val expired = changed.getOrElse(id, 0)
        val fs      = byTable.getOrElse(id, Nil)
        Option.when(expired > 0 || fs.nonEmpty)(
          TableExpiry(names.getOrElse(id, id.toString), expired, fs.size, fs.map(_.bytes).sum)
        )
      }
    val held     = pinned ++ last.toSeq.flatMap(_.held).filter(held_.contains)
    val unusable = (leftover.map(_.name) ++ unfinished.map(_.branch)).sorted
    unusable.foreach(b =>
      warn(
        s"Branch ${b} is unusable: the version it starts from expired, or its parent was " +
          s"dropped, before its creation finished. Remove it with `drop branch ${b}`"
      )
    )
    (
      Expiry(now_.floor, tables, goneSets.size, unusableBranches = unusable),
      record,
      reused.map(_ => (held, ids))
    )

  end expireFiles

  // The branches of a pass at their heads now, and those created since it listed them. A new
  // branch's creator checked its fork against the floors of `previous`, the record before this
  // pass's, so those are its floors until it has its own
  private def withNewBranches(
      c: LogCatalog,
      known: Seq[(LogCatalog, Long)],
      previous: RetentionRecord,
      record: RetentionRecord
  ): IndexedSeq[ExpiryBranch] =
    val listed = LogBranches.list(c.database, LogCatalog.parallelCalls)
    val ids    = known.map(_._1.branchId).toSet
    val byId   = listed.map(b => b.id -> b).toMap
    val added  = openBranches(c, listed, b => !ids.contains(b.id))
      ._1
      .flatMap(b => b.branchInfo.map(i => ExpiryBranch(b, previous.floorOf(i, byId), 0L)))
    def floor(b: LogCatalog) =
      b.branchInfo.fold(record.floorOf(b.branchId))(record.floorOf(_, byId))
    (known.map((b, _) => ExpiryBranch(b, floor(b), 0L)) ++ added)
      .map(b => b.copy(head = b.catalog.head))
      .toIndexedSeq

  // The files and partition sets that the versions `reused` read. One whose partition sets are
  // gone expired before its changeset was staged, which then fails its check
  private def reusedPaths(
      branches: Seq[ExpiryBranch],
      reused: Seq[StagedChanges.Reused],
      sets: PassPartitionSets
  ): Set[String] =
    val versions =
      for
        r <- reused
        b <- branches.find(_.catalog.branch == r.branch).toSeq
        if r.seq <= b.head && b.catalog.latest.readable(r.seq)
        relations = b.catalog.relations
        view      = CatalogView(relations, r.seq, sets)
        setPaths  =
          relations.partitionSets.entries.map((k, vs) => k._2 -> vs.last.row.set.path).toMap
        id <- r.table.fold(view.tables.map(_._1).toSeq)(Seq(_))
        if view.table(id).isDefined
      yield (view, id, setPaths, view.liveSets(id).flatMap(setPaths.get).toSet)
    val out = collection.mutable.Set.empty[String]
    if versions.nonEmpty then
      val stored = present(branches.head.catalog.database, versions.flatMap(_._4))
      versions.foreach { (view, id, setPaths, needed) =>
        if needed.subsetOf(stored) then
          foreachRead(view, id, setPaths)(out += _, out += _.path)
      }
    out.toSet

  end reusedPaths

  /**
    * The subscriptions that pin a branch's floors at `now`, from [[LogSubscriptions.byBranch]], and
    * the versions its incremental models recorded ([[LogSubscriptions.modelPins]])
    */
  private[lstore] def pinsOf(
      subscriptions: Map[String, Seq[(Long, SubscriptionRecord)]],
      now: Long
  ): (LogCatalog, Long) => Seq[SubscriptionRecord] =
    (b, h) =>
      subscriptions
        .getOrElse(LogSubscriptions.folderOf(b.branchId), Nil)
        .map(_._2)
        .filter(_.pinned(now)) ++ LogSubscriptions.modelPins(b, h, now)

  /**
    * Puts the stale record of each live subscription whose consumer lags more than its `max_lag`.
    * This pass pinned it, and passes keep pinning it for a grace period after the record, so a read
    * that started before the record finishes
    */
  private def markStale(
      branches: Seq[(LogCatalog, Long)],
      subscriptions: Map[String, Seq[(Long, SubscriptionRecord)]],
      now: Long
  ): Unit = branches.foreach { (b, h) =>
    val folder = LogSubscriptions.folderOf(b.branchId)
    val live   = subscriptions.getOrElse(folder, Nil).filter(_._2.isLive)
    if live.nonEmpty then
      val times = timesOf(b, h)
      live.foreach { (n, s) =>
        if LogSubscriptions.lagMillis(b, s, h, times, now) > s.maxLagMillis then
          LogSubscriptions.markStale(b.database, folder, n, s, now)
      }
  }

  /**
    * Fails with `VERSION_EXPIRED` when version `seq` of `table` (of the whole catalog when None) is
    * below the floor of branch `c` and no named snapshot pins it
    */
  def checkRetained(c: LogCatalog, table: Option[LogId], seq: Long, what: String): Unit =
    checkRetained(c, c.floor, table, seq, what)

  /** [[checkRetained]] against `floor`, the branch's floor as just read */
  private[lstore] def checkRetained(
      c: LogCatalog,
      floor: BranchFloor,
      table: Option[LogId],
      seq: Long,
      what: String
  ): Unit =
    val f = table.fold(floor.floor)(floor.of)
    if seq < f then
      val pinned = c
        .latest
        .snapshots
        .exists((_, s) => s.seq == seq && (s.table.isEmpty || s.table == table))
      if !pinned then
        throw StatusCode
          .VERSION_EXPIRED
          .newException(
            s"Version ${seq} of ${what} has expired: the oldest readable version is ${f}"
          )

  /** [[checkRetained]] for table or workspace `id`, named as at version `seq` */
  private[lstore] def checkRetained(c: LogCatalog, floor: BranchFloor, id: LogId, seq: Long): Unit =
    val view = c.at(seq)
    val name = view.table(id).map(_.name).orElse(view.workspace(id).map(_.name))
    checkRetained(c, floor, Some(id), seq, name.getOrElse(id.toString))

  /** [[checkRetained]] for version `seq` of the whole catalog and of each table and workspace */
  private[lstore] def checkAllRetained(c: LogCatalog, floor: BranchFloor, seq: Long): Unit =
    checkRetained(c, floor, None, seq, s"branch ${c.branch}")
    val view = c.at(seq)
    (view.tables.map(_._1) ++ view.workspaces.map(_._1)).foreach(checkRetained(c, floor, _, seq))

end CatalogExpiry
