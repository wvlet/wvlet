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
import wvlet.lang.compiler.pipeline.IncrementalState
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

/** The state of a subscription record */
enum SubscriptionState:
  case live,
    stale,
    dropped

/**
  * A record of a subscription: a named cursor on a branch, the last version its consumer finished
  * (`WvletFormal/LogCatalog/Subscriptions.lean`). Records are put at `subscriptions/<branch
  * id>/<name>/<n>.json` with the next `n`, so the latest one is in force and every change (create,
  * advance, stale, drop) is ordered against the others
  *
  * @param tables
  *   The followed tables by id; empty for every table of the branch
  * @param version
  *   The last version the consumer finished; it never moves back
  * @param timeMillis
  *   When the record was put: for a stale record, when the subscription turned stale
  */
case class SubscriptionRecord(
    name: String,
    branch: String,
    tables: Seq[LogId],
    version: Long,
    maxLagMillis: Long,
    timeMillis: Long,
    state: SubscriptionState = SubscriptionState.live
):
  def isLive: Boolean = state == SubscriptionState.live

  /** Whether a follower of `table` reads it */
  def follows(table: LogId): Boolean = tables.isEmpty || tables.contains(table)

  /**
    * Whether an expiry pass at `now` keeps the files a read from the cursor needs: while live, and
    * for one grace period after the stale record, so reads that began before it finish
    * (`Subscriptions.pinned`)
    */
  def pinned(now: Long, graceMillis: Long = LogStorage.GraceMillis): Boolean =
    state match
      case SubscriptionState.live =>
        true
      case SubscriptionState.stale =>
        now < timeMillis + graceMillis
      case SubscriptionState.dropped =>
        false

  def encode: Array[Byte] = JSONObject(
    Seq(
      "name"           -> JSONString(name),
      "branch"         -> JSONString(branch),
      "tables"         -> JSONArray(tables.map(t => JSONString(t.toString)).toIndexedSeq),
      "version"        -> JSONLong(version),
      "max_lag_millis" -> JSONLong(maxLagMillis),
      "time_millis"    -> JSONLong(timeMillis),
      "state"          -> JSONString(state.toString)
    )
  ).toJSON.getBytes(StandardCharsets.UTF_8)

end SubscriptionRecord

/**
  * Subscriptions of a database (`design/lstore-format.md`, Subscriptions). Writers put the next
  * record of a name; readers that know record `n` read `n + 1`, `n + 2`, ... until one is missing,
  * and list the name's folder only the first time
  */
object LogSubscriptions:
  val folder = "subscriptions/"

  /** The default `max_lag`: the default retention window */
  val DefaultMaxLagMillis: Long = 7L * 24 * 3600 * 1000

  private val NamePattern = "[a-z_][a-z0-9_]*".r

  private val LagPattern = "([0-9]+(?:\\.[0-9]+)?)\\s*([a-z]+)".r

  /**
    * The milliseconds of a `max_lag` such as `3 days`, `12 hours`, `30 minutes`, or `90 seconds`
    * (singular units too)
    */
  def parseMaxLag(text: String): Long =
    def invalid = StatusCode
      .INVALID_ARGUMENT
      .newException(s"Invalid max_lag: '${text}': use a number of days, hours, minutes, or seconds")
    text.trim.toLowerCase match
      case LagPattern(n, unit) =>
        val per =
          unit.stripSuffix("s") match
            case "day" =>
              86400000.0
            case "hour" =>
              3600000.0
            case "minute" =>
              60000.0
            case "second" =>
              1000.0
            case _ =>
              throw invalid
        val millis = (n.toDouble * per).toLong
        if millis <= 0 then
          throw invalid
        millis
      case _ =>
        throw invalid

  /** Checks that `name` is a valid subscription name: lowercase letters, digits, and `_` */
  def checkName(name: String): Unit =
    if !NamePattern.matches(name) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Invalid subscription name: ${name}: use lowercase letters, digits, and _, " +
            "starting with a letter or _"
        )

  /** The folder of the subscriptions of the branch with id `branchId` */
  def folderOf(branchId: String): String = s"${folder}${branchId}/"

  def path(c: LogCatalog, name: String, n: Long): String = path(folderOf(c.branchId), name, n)

  def path(branchFolder: String, name: String, n: Long): String =
    f"${branchFolder}${name}/${n}%020d.json"

  private def numberOf(p: String): Option[Long] = p
    .split('/')
    .lastOption
    .map(_.stripSuffix(".json"))
    .flatMap(_.toLongOption)

  /**
    * The latest record of `name` in `branchFolder` and its number, None when it has none. From
    * `known`, it reads the numbers after it; otherwise, or when `known` was collected, it lists
    */
  def latest(
      storage: LogStorage,
      branchFolder: String,
      name: String,
      known: Option[(Long, SubscriptionRecord)] = None
  ): Option[(Long, SubscriptionRecord)] =
    def listed: Option[(Long, SubscriptionRecord)] = storage
      .list(s"${branchFolder}${name}/", limit = Int.MaxValue)
      .flatMap(numberOf)
      .maxOption
      .flatMap(n => storage.read(path(branchFolder, name, n)).map(b => n -> decode(b)))
      .map(probe(storage, branchFolder, name, _))
    // Read again: after a drop and its collection, the numbers start over for a new subscription
    known
      .flatMap((n, _) => storage.read(path(branchFolder, name, n)).map(b => n -> decode(b)))
      .map(probe(storage, branchFolder, name, _))
      .orElse(listed)

  // The latest record at or after `from`, reading the numbers after it until one is missing
  private def probe(
      storage: LogStorage,
      branchFolder: String,
      name: String,
      from: (Long, SubscriptionRecord)
  ): (Long, SubscriptionRecord) =
    var current = from
    var next    = storage.read(path(branchFolder, name, current._1 + 1))
    while next.isDefined do
      current = (current._1 + 1, decode(next.get))
      next = storage.read(path(branchFolder, name, current._1 + 1))
    current

  /**
    * The latest record of each subscription of the branch whose folder is `branchFolder`, with its
    * number, by name; dropped ones included
    */
  def all(storage: LogStorage, branchFolder: String): Seq[(Long, SubscriptionRecord)] = latestOf(
    storage,
    storage.list(branchFolder, limit = Int.MaxValue)
  ).getOrElse(branchFolder, Nil)

  /**
    * The latest record of each subscription of every branch, by branch folder, from one listing of
    * `subscriptions/`
    */
  def byBranch(storage: LogStorage): Map[String, Seq[(Long, SubscriptionRecord)]] = latestOf(
    storage,
    storage.list(folder, limit = Int.MaxValue)
  )

  // The latest record of each (branch folder, name) among listed record paths
  private def latestOf(
      storage: LogStorage,
      paths: Seq[String]
  ): Map[String, Seq[(Long, SubscriptionRecord)]] =
    paths
      .flatMap { p =>
        p.stripPrefix(folder).split('/') match
          case Array(branch, name, file) =>
            numberOf(file).map((s"${folder}${branch}/", name) -> _)
          case _ =>
            None
      }
      .groupMapReduce(_._1)(_._2)(_ max _)
      .toSeq
      .sortBy(_._1)
      .flatMap { case ((branch, name), n) =>
        storage
          .read(path(branch, name, n))
          .map(b => branch -> probe(storage, branch, name, n -> decode(b)))
      }
      .groupMap(_._1)(_._2)

  /** The subscriptions of branch `c` that aren't dropped, by name */
  def of(c: LogCatalog): Seq[SubscriptionRecord] = all(c.database, folderOf(c.branchId))
    .map(_._2)
    .filter(_.state != SubscriptionState.dropped)

  /**
    * The live record of subscription `name` of branch `c`: fails with `SUBSCRIPTION_NOT_FOUND` when
    * there is none or it was dropped, and `SUBSCRIPTION_EXPIRED` when it is stale
    */
  def live(
      c: LogCatalog,
      name: String,
      known: Option[(Long, SubscriptionRecord)] = None
  ): (Long, SubscriptionRecord) =
    latest(c.database, folderOf(c.branchId), name, known) match
      case Some(r @ (_, s)) if s.isLive =>
        r
      case Some((_, s)) if s.state == SubscriptionState.stale =>
        throw StatusCode
          .SUBSCRIPTION_EXPIRED
          .newException(
            s"Subscription ${name} has expired: its consumer lagged more than " +
              s"${RetentionPolicy.daysText(s.maxLagMillis / 86400000.0)} days behind at version " +
              s"${s.version}. Drop and create it again, then rebuild what it fed"
          )
      case _ =>
        throw StatusCode.SUBSCRIPTION_NOT_FOUND.newException(s"Subscription not found: ${name}")

  /**
    * Creates subscription `name` of branch `c` at its head, following `tables` (every table when
    * empty). After putting the record, it puts the next retention record unchanged but for a tag:
    * an expiry pass reads the subscriptions inside its own retention put, so either the pass sees
    * the subscription, or the creator sees the pass's floors and starts again at the new head
    * (`Subscriptions.create_sees`)
    */
  def create(
      c: LogCatalog,
      name: String,
      tables: Seq[LogId],
      maxLagMillis: Long = DefaultMaxLagMillis,
      now: () => Long = () => System.currentTimeMillis()
  ): SubscriptionRecord =
    checkName(name)
    createAt(c, name, tables, maxLagMillis, now, None)

  // `create` with the cursor at `at` (the head when None, at most the head), for any name
  private def createAt(
      c: LogCatalog,
      name: String,
      tables: Seq[LogId],
      maxLagMillis: Long,
      now: () => Long,
      at: Option[Long]
  ): SubscriptionRecord =
    if maxLagMillis <= 0 then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"max_lag must be positive: ${maxLagMillis} ms")
    val storage                          = c.database
    val dir                              = folderOf(c.branchId)
    var own: Option[Long]                = None
    var done: Option[SubscriptionRecord] = None
    while done.isEmpty do
      val prev = latest(storage, dir, name)
      (prev, own) match
        case (Some((n, s)), None) if s.state != SubscriptionState.dropped =>
          throw StatusCode
            .SUBSCRIPTION_ALREADY_EXISTS
            .newException(s"Subscription ${name} already exists")
        case (Some((n, _)), Some(o)) if n != o =>
          throw StatusCode
            .SUBSCRIPTION_NOT_FOUND
            .newException(s"Subscription ${name} changed while it was created")
        case _ =>
      val (m, retention) = RetentionRecord.latest(storage)
      // Read after the retention record: no floor it records is above the head
      val head = c.head
      val n    = prev.fold(1L)(_._1 + 1)
      // No cursor below a floor this record shows: those versions may already be gone
      val floor  = retention.floorOf(c.branchId)
      val low    = tables.map(floor.of).maxOption.getOrElse(floor.floor)
      val record = SubscriptionRecord(
        name,
        c.branch,
        tables.distinct.sorted,
        at.fold(head)(_.max(low).min(head)),
        maxLagMillis,
        now()
      )
      if storage.putOwnIfAbsent(path(dir, name, n), record.encode) then
        own = Some(n)
        val ordered =
          try
            RetentionRecord.putTagged(storage, m + 1, retention, path(dir, name, n))
          catch
            case e: Throwable =>
              // Not ordered against expiry, which may have moved a floor past it: drop it, so
              // creating it again starts over
              try
                storage.putOwnIfAbsent(
                  path(dir, name, n + 1),
                  record.copy(state = SubscriptionState.dropped, timeMillis = now()).encode
                )
              catch
                case _: Throwable =>
              throw e
        if ordered then
          done = Some(record)
    end while
    done.get

  end createAt

  /**
    * The reserved name of the subscription that keeps source `source` of incremental model `model`,
    * of the database whose protocol id is `database`, readable from the version the model's last
    * build read. `-` and `.` are outside [[checkName]]'s names, and every object store and file
    * system keeps them in a path
    */
  def modelName(database: String, model: LogId, source: LogId): String =
    s"${modelPrefix(database, model)}${source}"

  /** The prefix of the [[modelName]]s of model `model` of database `database` */
  def modelPrefix(database: String, model: LogId): String =
    s"model-${database.toLowerCase}-${model}-"

  /**
    * Moves subscription `name` of branch `c`, following only `table`, to version `at` (at most the
    * head): advances it when it is live and behind `at`, keeps it when ahead, and otherwise
    * (missing, stale, dropped, or following another table) drops it and creates it again at `at`,
    * or at the table's floor when expiry passed `at`. For the reserved [[modelName]]s
    */
  def follow(
      c: LogCatalog,
      name: String,
      table: LogId,
      at: Long,
      now: () => Long = () => System.currentTimeMillis()
  ): SubscriptionRecord =
    val to = at.min(c.head)
    latest(c.database, folderOf(c.branchId), name) match
      case Some(r @ (_, s)) if s.isLive && s.tables == Seq(table) =>
        if s.version >= to then
          s
        else
          advanceFrom(c, name, to, Some(r), now)._2
      case other =>
        if other.exists(_._2.state != SubscriptionState.dropped) then
          drop(c, name, now)
        createAt(c, name, Seq(table), DefaultMaxLagMillis, now, Some(to))

  end follow

  /**
    * Moves the cursor of subscription `name` of branch `c` to `version`, which must be at or after
    * the current one and at most the head. Fails as [[live]] does when it is stale or gone
    */
  def advance(
      c: LogCatalog,
      name: String,
      version: Long,
      now: () => Long = () => System.currentTimeMillis()
  ): SubscriptionRecord = advanceFrom(c, name, version, None, now)._2

  /**
    * [[advance]] from `known`, the subscription's latest record a caller already read (probing the
    * next ones by name instead of listing), returning the new record and its number
    */
  def advanceFrom(
      c: LogCatalog,
      name: String,
      version: Long,
      from: Option[(Long, SubscriptionRecord)],
      now: () => Long = () => System.currentTimeMillis()
  ): (Long, SubscriptionRecord) =
    val storage = c.database
    val dir     = folderOf(c.branchId)
    var known   = from
    var done    = Option.empty[(Long, SubscriptionRecord)]
    while done.isEmpty do
      val (n, s) = live(c, name, known)
      if version < s.version || version > c.head then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Subscription ${name} can advance from version ${s.version} up to ${c
                .head}, not to ${version}"
          )
      val next = s.copy(version = version, timeMillis = now())
      if storage.putOwnIfAbsent(path(dir, name, n + 1), next.encode) then
        done = Some((n + 1, next))
      else
        known = Some((n, s))
    done.get

  end advanceFrom

  /** Drops subscription `name` of branch `c`, stale or live */
  def drop(c: LogCatalog, name: String, now: () => Long = () => System.currentTimeMillis()): Unit =
    val storage = c.database
    val dir     = folderOf(c.branchId)
    var done    = false
    while !done do
      latest(storage, dir, name) match
        case Some((n, s)) if s.state != SubscriptionState.dropped =>
          done = storage.putOwnIfAbsent(
            path(dir, name, n + 1),
            s.copy(state = SubscriptionState.dropped, timeMillis = now()).encode
          )
        case _ =>
          throw StatusCode.SUBSCRIPTION_NOT_FOUND.newException(s"Subscription not found: ${name}")

  /**
    * Puts the stale record after record `n` of a subscription at `now`; false when another record
    * landed first (an advance or a drop), which the next expiry pass sees
    */
  def markStale(
      storage: LogStorage,
      branchFolder: String,
      n: Long,
      s: SubscriptionRecord,
      now: Long
  ): Boolean = storage.putOwnIfAbsent(
    path(branchFolder, s.name, n + 1),
    s.copy(state = SubscriptionState.stale, timeMillis = now).encode
  )

  /**
    * The first version of branch `c` after `s`'s cursor, up to `head`, that changes a table it
    * follows (any commit when it follows every table), and that version's batch time; None when its
    * consumer is caught up
    */
  def firstChange(
      c: LogCatalog,
      s: SubscriptionRecord,
      head: Long,
      times: Seq[(Long, Long)]
  ): Option[(Long, Long)] =
    val after = times.filter(_._1 > s.version)
    firstChangedVersion(c, s, head).flatMap(v => after.find(_._1 >= v))

  /**
    * The first version in (`s.version`, `head`] that changes a table `s` follows: commits that
    * change no table (horizons, snapshots) don't count
    */
  def firstChangedVersion(c: LogCatalog, s: SubscriptionRecord, head: Long): Option[Long] =
    val relations = c.relations
    val followed  =
      if s.tables.isEmpty then
        relations.tables.entries.map(_._1).toSeq
      else
        s.tables
    val first = relations.firstChanges(followed, s.version)
    followed
      .flatMap { id =>
        (first.get(id) ++ relations.tables.versions(id).flatMap(v => Seq(v.addedSeq, v.removedSeq)))
          .filter(v => v > s.version && v <= head)
      }
      .minOption

  /**
    * The in-database cursors of branch `c` at `head`: each incremental model's recorded `base` (its
    * `wvlet.incremental.*` properties) pins the sources in its own database, as a live subscription
    * named `model:<table id>` with the default `max_lag` would. A model lagging past it stops
    * pinning without a stale record: its next build finds the version expired and rebuilds fully
    */
  def modelPins(c: LogCatalog, head: Long, now: Long): Seq[SubscriptionRecord] =
    val pins =
      c.at(head)
        .tables
        .flatMap { (id, row) =>
          IncrementalState
            .fromProperties(row.properties)
            .toSeq
            .flatMap { st =>
              // The next build reads a source from base, or after its own write when it wrote one
              // (lastFileChange is then base + 1). A source in another database has its own base;
              // one the build created has a provisional id
              st.sources
                .filter(_.base.isEmpty)
                .flatMap(src => LogId.parse(src.tableId).map(_ -> src.lastFileChange.max(st.base)))
                .filterNot(_._1.isRelative)
                .groupMap(_._2)(_._1)
                .toSeq
                .sortBy(_._1)
                .map { (cursor, ids) =>
                  SubscriptionRecord(
                    s"model:${id}",
                    c.branch,
                    ids.distinct.sorted,
                    cursor,
                    DefaultMaxLagMillis,
                    st.refreshedAtMillis
                  )
                }
            }
        }
        .toSeq
    if pins.isEmpty then
      pins
    else
      val times = CatalogExpiry.timesOf(c, head)
      pins.filter(p => lagMillis(c, p, head, times, now) <= p.maxLagMillis)

  end modelPins

  /** How far behind `s` lags at `now`, in milliseconds: 0 when caught up */
  def lagMillis(
      c: LogCatalog,
      s: SubscriptionRecord,
      head: Long,
      times: Seq[(Long, Long)],
      now: Long
  ): Long = firstChange(c, s, head, times).fold(0L)((_, t) => (now - t).max(0L))

  /**
    * Deletes the records no reader needs once they are older than `cutoff`, returning their paths
    * and sizes: each record whose next one is older than `cutoff` (oldest first, so the records
    * after any one left are dense), every record of a subscription whose drop record is, and the
    * records of branches whose folders aren't in `liveFolders`
    */
  def collect(storage: LogStorage, liveFolders: Set[String], cutoff: Long): Seq[(String, Long)] =
    val byName =
      storage
        .listInfo(folder)
        .flatMap { (p, info) =>
          p.stripPrefix(folder).split('/') match
            case Array(branch, name, file) =>
              numberOf(file).map(n => (s"${folder}${branch}/", name) -> (n, p, info))
            case _ =>
              None
        }
        .groupMap(_._1)(_._2)
    def old(info: Option[wvlet.lang.lstore.LogFileInfo]): Boolean = info.exists(
      _.modifiedMillis < cutoff
    )
    val gone = byName
      .toSeq
      .sortBy(_._1)
      .flatMap { case ((branch, name), records) =>
        val sorted  = records.sortBy(_._1)
        val last    = sorted.last
        val dropped =
          old(last._3) &&
            storage.read(last._2).exists(b => decode(b).state == SubscriptionState.dropped)
        if !liveFolders.contains(branch) then
          sorted.filter(r => old(r._3))
        else if dropped then
          sorted
        else
          sorted
            .zip(sorted.drop(1))
            .collect {
              case (r, next) if old(next._3) =>
                r
            }
      }
    gone.foreach((_, p, _) => storage.deleteAll(Seq(p)))
    gone.map((_, p, info) => p -> info.fold(0L)(_.size))

  end collect

  def decode(bytes: Array[Byte]): SubscriptionRecord =
    def invalid = StatusCode
      .UNSUPPORTED_LOG_FORMAT
      .newException(s"Invalid subscription record: ${String(bytes, StandardCharsets.UTF_8)}")
    val m =
      JsonRecord.parse("subscription record", bytes) match
        case JSONObject(e) =>
          e.toMap
        case _ =>
          throw invalid
    def str(k: String): String =
      m.get(k) match
        case Some(JSONString(s)) =>
          s
        case _ =>
          throw invalid
    def num(k: String): Long =
      m.get(k) match
        case Some(JSONLong(x)) =>
          x
        case Some(JSONDouble(x)) =>
          x.toLong
        case _ =>
          throw invalid
    def id(s: String): LogId =
      s.split('.').flatMap(_.toLongOption) match
        case Array(seq, tx, ord) =>
          LogId(seq, tx.toInt, ord.toInt)
        case _ =>
          throw invalid
    val tables =
      m.get("tables") match
        case Some(JSONArray(vs)) =>
          vs.map {
            case JSONString(s) =>
              id(s)
            case _ =>
              throw invalid
          }
        case _ =>
          throw invalid
    val state = SubscriptionState.values.find(_.toString == str("state")).getOrElse(throw invalid)
    SubscriptionRecord(
      str("name"),
      str("branch"),
      tables,
      num("version"),
      num("max_lag_millis"),
      num("time_millis"),
      state
    )

  end decode

end LogSubscriptions
