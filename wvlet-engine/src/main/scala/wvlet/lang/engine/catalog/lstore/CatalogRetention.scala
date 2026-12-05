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

import wvlet.lang.api.StatusCode
import wvlet.lang.lstore.LogStorage
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONDouble
import wvlet.uni.json.JSON.JSONLong
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue

import java.nio.charset.StandardCharsets

/**
  * How long versions stay readable: every version committed within the last `days`, and at least
  * the last `versions` versions. Versions older than both expire, and their files are deleted
  */
case class RetentionPolicy(days: Double = 7.0, versions: Int = 1):
  require(days >= 0, s"retention days must not be negative: ${days}")
  require(versions >= 1, s"retention must keep at least one version: ${versions}")

  def withDays(d: Double): RetentionPolicy  = copy(days = d)
  def withVersions(v: Int): RetentionPolicy = copy(versions = v)
  private[lstore] def windowMillis: Long    = (days * 24 * 3600 * 1000).toLong
  // Whole days print without a fraction, the same on the JVM and Scala.js
  override def toString: String =
    val d =
      if days == days.floor && days < Long.MaxValue then
        days.toLong.toString
      else
        days.toString
    s"${d} days, ${versions} versions"

  private[lstore] def toJSON: JSONObject = JSONObject(
    Seq("days" -> JSONDouble(days), "versions" -> JSONLong(versions))
  )

object RetentionPolicy:
  /** Table properties that override the database's policy for one table */
  val DaysProperty     = "retention.days"
  val VersionsProperty = "retention.versions"

  /** The policy of a table with `properties`, None when it doesn't override the database's */
  def ofTable(properties: Map[String, String], base: RetentionPolicy): Option[RetentionPolicy] =
    if !properties.contains(DaysProperty) && !properties.contains(VersionsProperty) then
      None
    else
      Some(
        RetentionPolicy(
          properties.get(DaysProperty).flatMap(_.toDoubleOption).getOrElse(base.days),
          properties.get(VersionsProperty).flatMap(_.toIntOption).getOrElse(base.versions)
        )
      )

/**
  * The oldest retained version of a branch: `floor` for the whole catalog, and per table where a
  * table's policy gives another one. Reads below a table's floor fail with `VERSION_EXPIRED`
  */
case class BranchFloor(floor: Long = 0L, tables: Map[LogId, Long] = Map.empty):
  def of(table: LogId): Long = tables.getOrElse(table, floor)

  /** The later floor of each table: floors never move back */
  def merge(other: BranchFloor): BranchFloor =
    val f    = floor.max(other.floor)
    val keys = tables.keySet ++ other.tables.keySet
    BranchFloor(f, keys.map(k => k -> of(k).max(other.of(k))).filter(_._2 != f).toMap)

/**
  * The retention policy of a database and the floor of each branch, keyed by [[branchKey]]. Stored
  * as `retention/<n>.json`, written put-if-absent with the next `n`, so the latest record replaces
  * the previous one atomically on any storage
  */
case class RetentionRecord(
    policy: RetentionPolicy = RetentionPolicy(),
    branches: Map[String, BranchFloor] = Map.empty
):
  def floorOf(key: String): BranchFloor = branches.getOrElse(key, BranchFloor())

  def merge(other: RetentionRecord): RetentionRecord = RetentionRecord(
    other.policy,
    (branches.keySet ++ other.branches.keySet)
      .map(k => k -> floorOf(k).merge(other.floorOf(k)))
      .toMap
  )

  def encode: Array[Byte] =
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
                        )
                    )
                  )
              }
          )
      )
    )
    json.toJSON.getBytes(StandardCharsets.UTF_8)

  end encode

end RetentionRecord

object RetentionRecord:
  val folder = "retention/"

  /**
    * The key of a branch in the record: `main`, or `<name>/<id>` so a re-created branch starts over
    */
  def branchKey(branch: String, id: String): String =
    if id.isEmpty then
      branch
    else
      s"${branch}/${id}"

  def path(n: Long): String = f"${folder}${n}%020d.json"

  private def numberOf(path: String): Option[Long] =
    path.stripPrefix(folder).stripSuffix(".json").toLongOption

  /** The latest record and its number; the default policy and no floors when there is none */
  def latest(storage: LogStorage): (Long, RetentionRecord) =
    storage
      .list(folder, limit = Int.MaxValue)
      .flatMap(p => numberOf(p).map(_ -> p))
      .maxByOption(_._1) match
      case None =>
        (0L, RetentionRecord())
      case Some((n, p)) =>
        storage.read(p) match
          case Some(bytes) =>
            (n, decode(bytes))
          case None =>
            // Replaced since the listing
            latest(storage)

  /**
    * Writes the record `f` makes from the latest one, merged so no floor moves back, retrying when
    * another process wrote a record first. Returns the written record. Older records stay: a writer
    * that read a stale latest number could otherwise re-create a removed slot below the latest
    * record, and its floors would never be read
    */
  def update(storage: LogStorage)(f: RetentionRecord => RetentionRecord): RetentionRecord =
    var written: Option[RetentionRecord] = None
    while written.isEmpty do
      val (n, current) = latest(storage)
      val next         = current.merge(f(current))
      if storage.putIfAbsent(path(n + 1), next.encode) then
        written = Some(next)
    written.get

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
    def id(s: String): LogId =
      s.split('.').flatMap(_.toLongOption) match
        case Array(seq, tx, ord) =>
          LogId(seq, tx.toInt, ord.toInt)
        case _ =>
          throw invalid
    val m        = obj(JSON.parse(String(bytes, StandardCharsets.UTF_8)))
    val p        = obj(m.getOrElse("policy", throw invalid))
    val policy   = RetentionPolicy(num(p("days")), num(p("versions")).toInt)
    val branches = obj(m.getOrElse("branches", throw invalid)).map { (k, v) =>
      val b      = obj(v)
      val tables =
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
            Map.empty[LogId, Long]
      k -> BranchFloor(num(b("floor")).toLong, tables)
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
  * the garbage removed after them
  */
case class Expiry(
    floor: Long,
    tables: Seq[TableExpiry],
    partitionSets: Int,
    orphans: Orphans = Orphans()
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
        "partition_sets" -> JSONLong(partitionSets)
      ) ++ orphans.fields
    ).toJSON

end Expiry

/**
  * File expiry over every branch of a database (`WvletFormal/LogCatalog/Expiry.lean`). A branch
  * retains each version at or above its floor and each named snapshot's version; a file is kept
  * when a retained version of any branch reads it, and a partition set when a retained version
  * holds its pointer live. Expiry is not a commit and changes no read at a retained version.
  */
object CatalogExpiry:

  /** A file or partition set some version of the log references */
  private[lstore] case class Ref(path: String, table: LogId, bytes: Long, isSet: Boolean)

  /** The floor `policy` gives branch `c` at time `now`, never below `prev` */
  def floorOf(c: LogCatalog, policy: RetentionPolicy, prev: BranchFloor, now: Long): BranchFloor =
    val relations = c.relations
    val head      = c.head
    val times     = relations
      .commits
      .at(head)
      .scan()
      .map(_._2)
      .toSeq
      .groupMapReduce(_.seq)(_.timeMillis)(_ max _)
      .toSeq
      .sortBy(_._1)
    def timeFloor(p: RetentionPolicy): Long = times
      .collectFirst {
        case (seq, t) if t >= now - p.windowMillis =>
          seq
      }
      .getOrElse(head + 1)
    val db         = prev.floor.max(timeFloor(policy).min(head - policy.versions + 1).max(0L))
    val overridden =
      relations
        .tables
        .entries
        .flatMap { (id, versions) =>
          RetentionPolicy
            .ofTable(versions.last.row.properties, policy)
            .map { p =>
              // The table's versions: each seq at which it changed
              val changes = relations.changes.versions(id).map(_.addedSeq).distinct.sorted
              val kth     =
                if changes.size >= p.versions then
                  changes(changes.size - p.versions)
                else
                  0L
              id -> timeFloor(p).min(kth)
            }
        }
        .toMap
    val tables = (prev.tables.keySet ++ overridden.keySet)
      .map(id => id -> prev.of(id).max(overridden.getOrElse(id, db)))
      .filter(_._2 != db)
      .toMap
    BranchFloor(db, tables)

  end floorOf

  // The paths of every file and partition set `view` reads for table `id`
  private def readAt(
      view: CatalogView,
      id: LogId,
      setPaths: Map[LogId, String],
      out: collection.mutable.Set[String]
  ): Unit =
    if view.table(id).isDefined then
      view.files(id).foreach((_, p) => out += p.file.path)
      view.liveItems(id)._2.foreach(p => setPaths.get(p).foreach(out += _))

  /**
    * Paths of the files and partition sets a retained version of branch `c` up to `head` reads,
    * plus every one added after the floor
    */
  def kept(c: LogCatalog, floor: BranchFloor, head: Long): Set[String] =
    val relations = c.relations
    val out       = collection.mutable.Set.empty[String]
    val setPaths  =
      relations.partitionSets.entries.map((k, vs) => k._2 -> vs.last.row.set.path).toMap
    relations
      .tables
      .entries
      .foreach { (id, versions) =>
        val ft = floor.of(id).min(head)
        if versions.exists(_.removedSeq > ft) then
          // What a read at the floor sees, inherited files included
          readAt(c.at(ft), id, setPaths, out)
          // A clone created after the floor inherits files from its parent's past
          versions
            .headOption
            .filter(v => v.addedSeq > ft && v.row.parent.isDefined)
            .foreach(v => readAt(c.at(v.addedSeq), id, setPaths, out))
          // Every file and partition set added after the floor
          relations
            .partitions
            .entriesFrom((id, FileId.min))
            .takeWhile(_._1._1 == id)
            .foreach((_, vs) => vs.filter(_.addedSeq > ft).foreach(v => out += v.row.file.path))
          relations
            .partitionSets
            .entriesFrom((id, LogId.min))
            .takeWhile(_._1._1 == id)
            .foreach { (_, vs) =>
              vs.filter(_.addedSeq > ft)
                .foreach { v =>
                  out += v.row.set.path
                  relations.setSource.rows(v.row, Nil).foreach((_, p) => out += p.file.path)
                }
            }
      }
    // Named snapshots pin their versions
    c.at(head)
      .snapshots
      .foreach { (_, s) =>
        val view = c.at(s.seq)
        s.table match
          case Some(id) =>
            readAt(view, id, setPaths, out)
          case None =>
            view.tables.foreach((id, _) => readAt(view, id, setPaths, out))
      }
    out.toSet

  end kept

  // The paths among `paths` that storage holds, listing each folder once
  private def present(storage: LogStorage, paths: Iterable[String]): Set[String] =
    paths
      .map(p => p.substring(0, p.lastIndexOf('/') + 1))
      .toSeq
      .distinct
      .flatMap(folder => storage.list(folder, limit = Int.MaxValue))
      .toSet

  // Every file and partition set the log of branch `c` up to `head` references, by path. Commits
  // applied after `head` are left out: `kept` didn't see them
  private[lstore] def referenced(c: LogCatalog, head: Long): Map[String, Ref] =
    val relations = c.relations
    val out       = collection.mutable.LinkedHashMap.empty[String, Ref]
    relations
      .partitions
      .entries
      .foreach { (k, vs) =>
        vs.filter(_.addedSeq <= head)
          .foreach(v => out(v.row.file.path) = Ref(v.row.file.path, k._1, v.row.file.bytes, false))
      }
    val sets =
      relations
        .partitionSets
        .entries
        .flatMap((k, vs) => vs.filter(_.addedSeq <= head).map(k._1 -> _.row))
        .toSeq
    // A partition set an earlier pass deleted names data files that pass deleted too
    val stored = present(c.database, sets.map(_._2.set.path))
    sets
      .filter((_, e) => stored.contains(e.set.path))
      .foreach { (t, e) =>
        out(e.set.path) = Ref(e.set.path, t, 0L, true)
        relations
          .setSource
          .rows(e, Nil)
          .foreach((_, p) => out(p.file.path) = Ref(p.file.path, t, p.file.bytes, false))
      }
    out.toMap

  /** The floor `policy` gives each of `branches` at `now`, keyed by its retention key */
  private[lstore] def floorsOf(
      branches: Seq[LogCatalog],
      policy: RetentionPolicy,
      current: RetentionRecord,
      now: Long
  ): Map[String, BranchFloor] =
    branches
      .map { b =>
        val key = b.retentionKey
        key -> floorOf(b, policy, current.floorOf(key), now)
      }
      .toMap

  /** The branches of the database of `c`, `main` first, each caught up */
  private[lstore] def branchesOf(c: LogCatalog): Seq[LogCatalog] =
    val main = c.onBranch(wvlet.lang.lstore.LogBranches.Main)
    main +: main.branches.map(b => main.onBranch(b.name))

  /**
    * Advances the floors of every branch of the database of `c` by `policy` (the recorded one when
    * None) at time `now`, then deletes the files and partition sets no retained version of any
    * branch reads, then the garbage older than the grace period ([[CatalogOrphans]]). The result is
    * that of branch `c`, counting files deleted from every branch
    */
  def expire(
      c: LogCatalog,
      policy: Option[RetentionPolicy] = None,
      now: Long = System.currentTimeMillis()
  ): Expiry =
    val e = expireFiles(c, policy, now)
    e.copy(orphans = CatalogOrphans.remove(c, now))

  private def expireFiles(c: LogCatalog, policy: Option[RetentionPolicy], now: Long): Expiry =
    val storage = c.database
    // Each branch's version this pass covers; later commits keep all their files
    val branches = branchesOf(c).map(b => b -> b.head)
    val before   = RetentionRecord.latest(storage)._2
    // Record the floors before deleting, so no read starts below them
    val record =
      RetentionRecord.update(storage) { current =>
        val p = policy.getOrElse(current.policy)
        RetentionRecord(p, floorsOf(branches.map(_._1), p, current, now))
      }
    val keep = branches.flatMap((b, h) => kept(b, record.floorOf(b.retentionKey), h)).toSet
    val refs = branches.flatMap((b, h) => referenced(b, h)).toMap
    // Data files before partition sets, so an interrupted pass leaves no unlisted data file
    val gone = refs
      .values
      .filterNot(r => keep.contains(r.path))
      .toSeq
      .sortBy(r => (r.isSet, r.path))
    // Files an earlier pass deleted are not counted again
    val stored  = present(storage, gone.map(_.path))
    val deleted = gone.filter(r => stored.contains(r.path))
    deleted.foreach(r => storage.delete(r.path))
    val (sets, files) = deleted.partition(_.isSet)
    val prev          = before.floorOf(c.retentionKey)
    val now_          = record.floorOf(c.retentionKey)
    val names         = c.relations.tables.entries.map((id, vs) => id -> vs.last.row.name).toMap
    val byTable       = files.groupBy(_.table)
    val tables        = (names.keySet ++ byTable.keySet)
      .toSeq
      .sorted
      .flatMap { id =>
        val changes = c.relations.changes.versions(id).map(_.addedSeq).distinct
        val expired = changes.count(s => s >= prev.of(id) && s < now_.of(id))
        val fs      = byTable.getOrElse(id, Nil)
        Option.when(expired > 0 || fs.nonEmpty)(
          TableExpiry(names.getOrElse(id, id.toString), expired, fs.size, fs.map(_.bytes).sum)
        )
      }
    Expiry(now_.floor, tables, sets.size)

  end expireFiles

  /**
    * Fails with `VERSION_EXPIRED` when version `seq` of `table` (of the whole catalog when None) is
    * below the floor of branch `c` and no named snapshot pins it
    */
  def checkRetained(c: LogCatalog, table: Option[LogId], seq: Long, what: String): Unit =
    val floor = c.retention.floorOf(c.retentionKey)
    val f     = table.fold(floor.floor)(floor.of)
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

end CatalogExpiry
