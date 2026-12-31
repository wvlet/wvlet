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
package wvlet.lang.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.cloud.storage.ObjectInfo
import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.cloud.storage.StorageException
import wvlet.uni.http.HttpException

import java.io.IOException

/** Runs `n` independent calls, in parallel where the platform can; results are in call order */
trait ParallelCalls:
  def apply[A](n: Int)(call: Int => A): IndexedSeq[A]

object ParallelCalls:
  /** One call after another, on the caller's thread */
  val sequential: ParallelCalls =
    new ParallelCalls:
      override def apply[A](n: Int)(call: Int => A): IndexedSeq[A] = (0 until n).map(call)

/** Runs the put of a new file ([[LogStorage.putNew]]), again where its connection was lost */
trait NewFilePut:
  def apply(put: () => Unit): Unit

object NewFilePut:
  /** Sent once, as any other put */
  val once: NewFilePut =
    new NewFilePut:
      override def apply(put: () => Unit): Unit = put()

/**
  * A [[LogStorage]] under the prefix `root` of an object store (S3, GCS, Azure, or an S3-compatible
  * service). Each call is one request, or one listing:
  *   - `putIfAbsent` is the store's conditional create (S3 and Azure `If-None-Match: *`, GCS
  *     `ifGenerationMatch=0`): of several writers of one path at most one wins, and a reader sees
  *     the whole object or none. An acknowledged put is durable.
  *   - `put` is a plain put, which replaces the object atomically. The format replaces only files
  *     whose every writer writes the same bytes, so no step needs a rename or a compare-and-swap.
  *   - `list` lists the prefix once and sorts; `listInfo` takes sizes and times from that listing.
  *
  * A timeout, a lost connection, throttling, or a server error raises an `IOException`, after which
  * the write may or may not have landed: the committer puts the same bytes again, and reads
  * `log/<seq>` back when the name is taken. Other refusals (access denied, a missing bucket) raise
  * a [[WvletLangException]] that stops the caller.
  *
  * @param parallel
  *   runs `deleteAll`'s deletes, one request each
  * @param newFilePut
  *   sends the puts of new files
  */
class ObjectLogStorage(
    val store: ObjectStore,
    root: ObjectUri,
    parallel: ParallelCalls = ParallelCalls.sequential,
    newFilePut: NewFilePut = NewFilePut.once
) extends LogStorage:
  // The key prefix of every path, ending with `/` unless the database is the whole bucket
  private val base: String =
    val k = root.key.stripPrefix("/").stripSuffix("/")
    if k.isEmpty then
      ""
    else
      s"${k}/"

  /** The URI of the database's folder, such as `s3://bucket/prefix/db` */
  val rootUri: ObjectUri = root.copy(key = base.stripSuffix("/"))

  /** The URI of `path` of the database */
  def uriOf(path: String): ObjectUri = root.copy(key = s"${base}${path}")

  override def read(path: String): Option[Array[Byte]] =
    LogStorage.checkPath(path)
    call("read", path) {
      try
        Some(store.get(uriOf(path)))
      catch
        case e: StorageException if e.isNotFound =>
          None
    }

  override def readRange(path: String, offset: Long, length: Long): Option[Array[Byte]] =
    LogStorage.checkPath(path)
    call("readRange", path) {
      try
        Some(store.getRange(uriOf(path), offset, length))
      catch
        case e: StorageException if e.isNotFound =>
          None
    }

  /**
    * True when this call created the object. A put retried after a lost answer can find its own
    * object and return false: callers that must know read the path back, as the committer does
    */
  override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean =
    LogStorage.checkPath(path)
    call("putIfAbsent", path)(store.putIfAbsent(uriOf(path), bytes).isDefined)

  override def put(path: String, bytes: Array[Byte]): Unit =
    LogStorage.checkPath(path)
    call("put", path)(store.put(uriOf(path), bytes))

  override def putNew(path: String, bytes: Array[Byte]): Unit =
    LogStorage.checkPath(path)
    call("put", path)(newFilePut(() => store.put(uriOf(path), bytes)))

  override def putNewStream(path: String)(write: java.io.OutputStream => Unit): Unit =
    val out = java.io.ByteArrayOutputStream()
    write(out)
    putNew(path, out.toByteArray)

  override def delete(path: String): Unit =
    LogStorage.checkPath(path)
    call("delete", path)(store.delete(uriOf(path)))

  override def deleteAll(paths: Seq[String]): Unit =
    paths.foreach(LogStorage.checkPath)
    val ps = paths.toIndexedSeq
    parallel(ps.size)(i => delete(ps(i)))

  override def info(path: String): Option[LogFileInfo] =
    LogStorage.checkPath(path)
    call("info", path)(store.head(uriOf(path))).flatMap(fileInfo)

  override def list(prefix: String, after: Option[String], limit: Int): Seq[String] = listed(
    prefix,
    after,
    limit
  ).map(_._1)

  override def listInfo(prefix: String): Seq[(String, Option[LogFileInfo])] = listed(
    prefix,
    None,
    Int.MaxValue
  ).map((p, i) => p -> fileInfo(i))

  // uni returns the whole listing, which is garbage once the entries to keep are out of it
  override def listInfoWhere(
      prefix: String
  )(keep: (String, Option[LogFileInfo]) => Boolean): Seq[(String, Option[LogFileInfo])] =
    objectsOf(prefix).map((p, o) => p -> fileInfo(o)).filter((p, i) => keep(p, i)).toIndexedSeq

  private def listed(prefix: String, after: Option[String], limit: Int): Seq[(String, ObjectInfo)] =
    objectsOf(prefix).filter((p, _) => after.forall(p > _)).toSeq.sortBy(_._1).take(limit)

  private def objectsOf(prefix: String): Iterator[(String, ObjectInfo)] =
    LogStorage.checkPrefix(prefix)
    val objects = call("list", prefix)(store.list(uriOf(prefix), recursive = true))
    objects
      .iterator
      .filter(o => !o.isDirectory && o.uri.key.startsWith(base))
      .map(o => o.uri.key.stripPrefix(base) -> o)
      // Names another tool made under the prefix that the format never uses, such as `a//b`
      .filter((p, _) => p.startsWith(prefix) && isStoragePath(p))

  private def isStoragePath(path: String): Boolean =
    try
      LogStorage.checkPath(path)
      true
    catch
      case _: WvletLangException =>
        false

  private def fileInfo(o: ObjectInfo): Option[LogFileInfo] = o
    .lastModified
    .flatMap(ObjectLogStorage.parseTime)
    .map(LogFileInfo(o.size, _))

  // Turns the store's errors into what LogStorage callers expect
  private def call[A](what: String, path: String)(body: => A): A =
    try
      body
    catch
      case e: Exception if ObjectLogStorage.isThrottled(e) =>
        throw LogThrottledException(s"${what} of ${uriOf(path)} was throttled: ${e.getMessage}", e)
      case e: Exception if ObjectLogStorage.isTransient(e) =>
        throw IOException(s"${what} of ${uriOf(path)} failed: ${e.getMessage}", e)
      case e: StorageException =>
        val code =
          if e.statusCode.exists(s => s == 401 || s == 403) then
            StatusCode.PERMISSION_DENIED
          else
            StatusCode.UNEXPECTED_STATE
        throw code.newException(s"${what} of ${uriOf(path)} failed: ${e.getMessage}", e)

end ObjectLogStorage

object ObjectLogStorage:
  /** The storage of the database at `uri` (such as `s3://bucket/prefix/db`) in `store` */
  def apply(
      store: ObjectStore,
      uri: String,
      parallel: ParallelCalls = ParallelCalls.sequential
  ): ObjectLogStorage = new ObjectLogStorage(store, ObjectUri.parse(uri), parallel)

  private val throttleCodes = Set(
    "SlowDown",
    "Throttling",
    "ThrottlingException",
    "ServiceUnavailable",
    "ServerBusy",
    "rateLimitExceeded"
  )

  private val transientCodes =
    throttleCodes ++
      Set(
        "RequestTimeout",
        "RequestTimeTooSkewed",
        "InternalError",
        "OperationTimedOut",
        "backendError"
      )

  /**
    * Whether `e` leaves a request's outcome unknown, or may pass when it is sent again: no answer
    * (a timeout or a lost connection), throttling, or a server error
    */
  def isTransient(e: Throwable): Boolean =
    e match
      case _: IOException =>
        true
      case s: StorageException =>
        s.statusCode.exists(c => c >= 500 || c == 408 || c == 429) ||
        transientCodes.contains(s.code) ||
        (s.statusCode.isEmpty && causedByTransient(s))
      case h: HttpException =>
        h.isRetryable || h.statusCode.isEmpty || h.statusCode.contains(429)
      case _ =>
        false

  /** Whether the store refused `e`'s request to slow its sender down: HTTP 429 or 503, or a code */
  def isThrottled(e: Throwable): Boolean =
    e match
      case s: StorageException =>
        s.statusCode.exists(c => c == 429 || c == 503) || throttleCodes.contains(s.code) ||
        (s.statusCode.isEmpty && Option(s.getCause).exists(c => (c ne s) && isThrottled(c)))
      case h: HttpException =>
        h.statusCode.exists(c => c == 429 || c == 503)
      case _ =>
        false

  private def causedByTransient(e: Throwable): Boolean = Option(e.getCause).exists(c =>
    (c ne e) && isTransient(c)
  )

  private val months = Seq(
    "Jan",
    "Feb",
    "Mar",
    "Apr",
    "May",
    "Jun",
    "Jul",
    "Aug",
    "Sep",
    "Oct",
    "Nov",
    "Dec"
  )

  private val Iso = """(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(\.\d+)?(Z|[+-]00:?00)""".r
  private val Rfc1123  = """\w{3}, (\d{1,2}) (\w{3}) (\d{4}) (\d{2}):(\d{2}):(\d{2}) GMT""".r
  private val DayMilli = 86400000L

  /**
    * Epoch milliseconds of an object's modification time as stores send it: ISO-8601 in UTC
    * (`2026-12-05T10:11:12.345Z`, in listings) or RFC 1123 (`Sat, 05 Dec 2026 10:11:12 GMT`, in
    * HEAD answers). None for another form, so garbage collection keeps such a file
    */
  def parseTime(s: String): Option[Long] =
    s.trim match
      case Iso(y, mo, d, h, mi, sec, frac, _) =>
        val millis = Option(frac).map(f => (f.drop(1) + "00").take(3).toInt).getOrElse(0)
        Some(epochMillis(y.toInt, mo.toInt, d.toInt, h.toInt, mi.toInt, sec.toInt) + millis)
      case Rfc1123(d, mon, y, h, mi, sec) =>
        val m = months.indexOf(mon)
        Option.when(m >= 0)(epochMillis(y.toInt, m + 1, d.toInt, h.toInt, mi.toInt, sec.toInt))
      case _ =>
        None

  // Days from 1970-01-01 of a proleptic Gregorian date (Howard Hinnant's days_from_civil)
  private def epochMillis(y0: Int, m: Int, d: Int, h: Int, mi: Int, s: Int): Long =
    val y =
      (
        if m <= 2 then
          y0 - 1
        else
          y0
      ).toLong
    val era = Math.floorDiv(y, 400L)
    val yoe = y - era * 400
    val mp  = (m + 9) % 12
    val doy = (153 * mp + 2) / 5 + d - 1
    val doe = yoe * 365 + yoe / 4 - yoe / 100 + doy
    val day = era * 146097 + doe - 719468
    day * DayMilli + ((h * 60L + mi) * 60L + s) * 1000L

end ObjectLogStorage
