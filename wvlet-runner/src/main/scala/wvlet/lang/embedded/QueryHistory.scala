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
package wvlet.lang.embedded

import wvlet.lang.api.StatementSecrets
import wvlet.lang.api.StatusCode
import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.WvletHome
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Field
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.Schema
import wvlet.lang.engine.vector.Vec
import wvlet.lang.skill.SkillEnv
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.PermSet
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ULID

import scala.collection.mutable
import scala.util.control.NonFatal

/** A finished query of an embedded engine, as table `queries` of the history has it */
private[lang] case class QueryRecord(
    id: String,
    startedAtMillis: Long,
    durationMillis: Long,
    status: String,
    errorCode: Option[String],
    error: Option[String],
    rowCount: Option[Long],
    language: String,
    client: String,
    database: Option[String],
    query: String
)

private[lang] object QueryRecord:
  /** Longer texts are cut, which bounds the size of the history */
  val MaxTextLength = 16 * 1024

  /**
    * The record of a query that ended, without secrets and without the values of parameters,
    * `valueTexts`
    */
  def of(
      text: String,
      valueTexts: Seq[String],
      language: QueryLanguage,
      client: String,
      database: Option[String],
      startedAtMillis: Long,
      durationMillis: Long,
      rowCount: Option[Long],
      failure: Option[Throwable]
  ): QueryRecord =
    // The JDBC driver wraps errors
    val error = failure.map(e =>
      Iterator
        .iterate(e)(_.getCause)
        .takeWhile(_ != null)
        .take(10)
        .collectFirst { case w: WvletLangException =>
          w
        }
        .getOrElse(e)
    )
    val code = error.map {
      case e: WvletLangException =>
        e.statusCode
      case _ =>
        StatusCode.INTERNAL_ERROR
    }
    QueryRecord(
      id = ULID.newULIDString,
      startedAtMillis = startedAtMillis,
      durationMillis = durationMillis,
      status =
        code match
          case None =>
            "succeeded"
          case Some(StatusCode.QUERY_CANCELLED) =>
            "cancelled"
          case _ =>
            "failed"
      ,
      errorCode = code.map(_.name),
      error = error.map(e => cut(withoutValues(messageOf(e), text, valueTexts))),
      rowCount = rowCount,
      language = language.toString.toLowerCase,
      client = client,
      database = database.map(UrlRedaction.redact),
      query = cut(UrlRedaction.redact(text))
    )

  end of

  private def messageOf(e: Throwable): String = Option(e.getMessage).getOrElse(
    e.getClass.getSimpleName
  )

  // A message may quote a value, such as one that a cast rejects
  private def withoutValues(message: String, text: String, valueTexts: Seq[String]): String =
    val hidden = (valueTexts ++ valueTexts.filter(_.contains('\n')).flatMap(_.linesIterator))
      .filter(_.nonEmpty)
      .distinct
      .sortBy(-_.length)
      .foldLeft(message)(replaceWord)
    StatementSecrets.valuesIn(text).hide(UrlRedaction.redact(hidden))

  // Not inside a longer word or number, so that a value such as 1 leaves the rest readable
  private def replaceWord(message: String, value: String): String =
    val out            = StringBuilder()
    var pos            = 0
    var at             = message.indexOf(value)
    def inWord(i: Int) = i >= 0 && i < message.length && message(i).isLetterOrDigit
    while at >= 0 do
      val end = at + value.length
      if (inWord(at - 1) && value.head.isLetterOrDigit) ||
        (inWord(end) && value.last.isLetterOrDigit)
      then
        at = message.indexOf(value, at + 1)
      else
        out.append(message.substring(pos, at)).append("***")
        pos = end
        at = message.indexOf(value, end)
    out.append(message.substring(pos)).toString

  private def cut(s: String): String =
    if s.length <= MaxTextLength then
      s
    else
      s"${s.take(MaxTextLength)}…"

end QueryRecord

/**
  * The history that the engines of this process write to `folder`. A query only adds its record to
  * a queue, which [[HistoryFlushCompat]] writes in batches, and a failure to write only drops
  * records
  */
private[lang] class QueryHistory(folder: String) extends LogSupport:
  import QueryHistory.*

  private val pending       = mutable.ArrayBuffer.empty[QueryRecord]
  private val writeLock     = Object()
  private var retryAtMillis = 0L

  // Opened by the first write, and again after a failure, such as a deleted folder
  private var openStore: Option[QueryHistoryStore] = None

  private val flusher = HistoryFlushCompat.flusher(() => write())

  def record(r: QueryRecord): Unit =
    val size = pending.synchronized {
      if pending.size < MaxPending then
        pending += r
      pending.size
    }
    flusher.added(size)

  /** Write what was recorded, waiting for a limited time */
  def flush(): Unit = flusher.flush(FlushTimeoutMillis)

  private def write(): Unit = writeLock.synchronized {
    val records = pending.synchronized {
      val r = pending.toList
      pending.clear()
      r
    }
    val now = System.currentTimeMillis()
    if records.nonEmpty && now >= retryAtMillis then
      try
        append(records)
        maintain(now)
      catch
        case NonFatal(e) =>
          openStore = None
          retryAtMillis = now + RetryMillis
          debug(s"Dropped ${records.size} records of the query history in ${folder}: ${e}")
  }

  // The records are saved already, so a failure doesn't stop recording
  private def maintain(nowMillis: Long): Unit =
    try
      openStore.foreach(_.maintain(nowMillis))
    catch
      case NonFatal(e) =>
        debug(s"Failed to clean up the query history in ${folder}: ${e}")

  private def append(records: Seq[QueryRecord]): Unit =
    // The folder may be deleted at any time, also while this process runs
    if !FileSystem.isDirectory(IOPath.parse(folder)) then
      openStore = None
    val store = openStore.getOrElse(QueryHistoryStore(folder))
    store.append(records)
    openStore = Some(store)

end QueryHistory

private[lang] object QueryHistory:
  /** Set to `off` to record no query of a user or a machine */
  val EnvName = "WVLET_HISTORY"

  private val MaxPending         = 10000
  private val FlushTimeoutMillis = 2000L
  private val RetryMillis        = 60000L

  private val histories = mutable.Map.empty[String, QueryHistory]

  /** The history in `folder`, which the engines of this process share */
  def in(folder: String): QueryHistory = histories.synchronized {
    histories.getOrElseUpdate(folder, QueryHistory(folder))
  }

  /** The user's history, unless it is turned off or there is no home folder */
  def ofUser: Option[QueryHistory] =
    val off =
      SkillEnv.get(EnvName).exists(v => Set("off", "false", "0").contains(v.trim.toLowerCase)) ||
        sys.props.get("wvlet.sbt.testing").contains("true")
    if off then
      None
    else
      try
        Some(in(WvletHome.pathOf("history")))
      catch
        case NonFatal(_) =>
          None

end QueryHistory

/** Appends records to table `queries` of the L-Store database `folder` */
private[lang] class QueryHistoryStore(folder: String, maxBytes: Long = QueryHistoryStore.MaxBytes)
    extends LogSupport:
  import QueryHistoryStore.*

  // Opened by the first append, off the thread that runs queries
  private lazy val warehouse: LogWarehouse =
    val path = IOPath.parse(folder)
    if !FileSystem.isDirectory(path) then
      FileSystem.createDirectoryIfNotExists(path)
      try
        FileSystem.setPermissions(path, PermSet("rwx------"))
      catch
        // Such as on Windows, where the user's home folder is private
        case NonFatal(e) =>
          debug(s"Could not make ${folder} private: ${e}")
    val w = new LogWarehouse(folder, LogWarehouse.openOrCreate(folder))
    if !w.exists(TableName) then
      try
        w.create(TableName, schema, cleanedAt(System.currentTimeMillis()), replace = false)
      catch
        // Another process created it first
        case NonFatal(_) if LogWarehouse(folder).exists(TableName) =>
          ()
      // Deleted records leave the disk after a day, not after the default 7
      w.setRetention(None, days = Some(1.0), versions = None)
    w

  def append(records: Seq[QueryRecord]): Unit = warehouse.append(
    TableName,
    schema,
    Seq(batchOf(records))
  )

  /** Keep the files few, and delete old records */
  def maintain(nowMillis: Long): Unit =
    warehouse.rewriteIfDue(TableName)
    warehouse.compactIfDue()
    warehouse.expireIfDue()
    cleanUpIfDue(nowMillis)

  /** Delete old records, at most once a day over all processes */
  def cleanUpIfDue(nowMillis: Long): Unit =
    val cleaned = warehouse
      .table(TableName)
      .properties
      .get(CleanedAtProperty)
      .flatMap(_.toLongOption)
      .getOrElse(0L)
    if nowMillis - cleaned > DayMillis then
      warehouse.setProperties(TableName, cleanedAt(nowMillis))
      cleanUp(nowMillis)

  private[embedded] def cleanUp(nowMillis: Long): Unit =
    val engine = WvletEmbed.open(WvletEmbedConfig().withDatabase(folder).withHistory(false))
    try
      def deleteBefore(millis: Long): Unit = engine.query(
        s"from ${TableName} where started_at < ? delete",
        Seq(
          TypedParameter(
            "timestamp",
            java.time.Instant.ofEpochMilli(millis).toString.stripSuffix("Z")
          )
        )
      )
      deleteBefore(nowMillis - RetentionDays * DayMillis)
      warehouse.refresh()
      if warehouse.tableBytes(TableName) > maxBytes then
        // Half of it, so that a full history isn't cut each day
        val rows   = engine.query(s"from ${TableName} agg _.count as n").rows.head.getLong("n")
        val middle = engine
          .query(
            s"from ${TableName} order by started_at limit ${(rows + 1) / 2} agg started_at.max as t"
          )
          .rows
          .head
          .getString("t")
        engine.query(
          s"from ${TableName} where started_at <= ? delete",
          Seq(TypedParameter("timestamp", middle))
        )
      warehouse.refresh()
      warehouse.expireNow()
    finally
      engine.close()
    end try

  end cleanUp

end QueryHistoryStore

private[lang] object QueryHistoryStore:
  val TableName = "queries"

  val RetentionDays  = 90L
  val MaxBytes: Long = 100L << 20

  private val DayMillis         = 24 * 3600 * 1000L
  private val CleanedAtProperty = "wvlet.history.cleaned_at"

  private def cleanedAt(millis: Long) = Map(CleanedAtProperty -> millis.toString)

  private val columns: IndexedSeq[(String, PType, QueryRecord => Any)] = IndexedSeq(
    ("id", PType.Str, _.id),
    ("started_at", PType.Timestamp, _.startedAtMillis * 1000L),
    ("duration_ms", PType.Int64, _.durationMillis),
    ("status", PType.Str, _.status),
    ("error_code", PType.Str, _.errorCode.orNull),
    ("error", PType.Str, _.error.orNull),
    ("row_count", PType.Int64, _.rowCount.orNull),
    ("language", PType.Str, _.language),
    ("client", PType.Str, _.client),
    ("database", PType.Str, _.database.orNull),
    ("query", PType.Str, _.query)
  )

  private val schema = Schema(columns.map((name, t, _) => Field(name, t)))

  private def batchOf(records: Seq[QueryRecord]): Batch = Batch(
    columns.map((_, t, read) => Vec.fromValues(t, records.map(read))).toArray,
    records.size
  )

end QueryHistoryStore

/** The last `limit` distinct texts */
private[embedded] class RecentTexts(limit: Int):
  private val kept = mutable.LinkedHashSet.empty[String]

  def add(texts: Seq[String]): Unit = kept.synchronized {
    texts.foreach { t =>
      kept -= t
      kept += t
    }
    while kept.size > limit do
      kept -= kept.head
  }

  def texts: Seq[String] = kept.synchronized(kept.toSeq)

end RecentTexts
