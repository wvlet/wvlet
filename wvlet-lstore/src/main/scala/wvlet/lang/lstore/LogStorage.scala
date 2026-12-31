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

/**
  * Where a log lives: a local folder or an object prefix. Paths are relative to the store's root
  * and use `/` as the separator.
  *
  * Implementations must be safe to call from several threads.
  */
trait LogStorage:
  /** The bytes at `path`, or None when nothing is there */
  def read(path: String): Option[Array[Byte]]

  /**
    * Creates `path` with `bytes` unless it exists; true when this call created it. When it returns,
    * the bytes are durable, and a reader sees either all of them or no file.
    */
  def putIfAbsent(path: String, bytes: Array[Byte]): Boolean

  /**
    * [[putIfAbsent]] for a writer whose `bytes` are its own (they hold an id no other writer uses):
    * true when `path` holds `bytes` after the call, also when an earlier try whose answer was lost,
    * or that the store sent again, created it; false when another writer's object is there. An
    * `IOException` puts the same bytes again, up to `tries` times, then propagates. After a
    * [[LogThrottledException]], it first `wait`s a random time below a bound that doubles from
    * [[LogStorage.ThrottleBackoffMillis]] with each throttled try, for up to
    * [[LogStorage.ThrottledTries]] throttled tries besides `tries`
    */
  def putOwnIfAbsent(
      path: String,
      bytes: Array[Byte],
      tries: Int = 3,
      wait: Long => Unit = CommitterCompat.sleep
  ): Boolean =
    var result    = Option.empty[Boolean]
    var left      = tries
    var throttled = 0
    while result.isEmpty do
      try
        if putIfAbsent(path, bytes) then
          result = Some(true)
        else
          read(path) match
            case Some(found) =>
              result = Some(java.util.Arrays.equals(found, bytes))
            case None =>
              // Deleted since the put: put again
              left -= 1
              if left <= 0 then
                result = Some(false)
      catch
        case e: LogThrottledException if throttled < LogStorage.ThrottledTries =>
          // Throttled tries don't count toward `tries`, so the wait can grow to its longest bound
          wait(LogStorage.throttleWait(throttled))
          throttled += 1
        case e: java.io.IOException =>
          left -= 1
          if left <= 0 then
            throw e
    result.get

  end putOwnIfAbsent

  /**
    * The bytes at `path` in chunks of at most about `chunkSize` bytes, read as the iterator
    * advances, or None when nothing is there. For reading a large file without holding it whole
    */
  def readChunks(path: String, chunkSize: Int = 8 << 20): Option[Iterator[Array[Byte]]] = read(path)
    .map(Iterator.single)

  /**
    * `length` bytes of `path` from `offset`, or None when nothing is there. Fewer bytes come back
    * when the file ends before them. Stores with ranged reads fetch only the range
    */
  def readRange(path: String, offset: Long, length: Long): Option[Array[Byte]] = read(path).map(b =>
    java
      .util
      .Arrays
      .copyOfRange(b, offset.min(b.length).toInt, (offset + length).min(b.length).toInt)
  )

  /** Paths starting with `prefix`, sorted, after `after` when given, at most `limit` of them */
  def list(prefix: String, after: Option[String] = None, limit: Int = 1000): Seq[String]

  /**
    * Writes `path`, replacing it. For segments and entry files only, never for `log/` or `roots/`
    */
  def put(path: String, bytes: Array[Byte]): Unit

  /**
    * Removes `path` when it exists. Like [[put]], never for `log/` or `roots/`, except for the
    * garbage collection of a dropped branch's log and of superseded roots, log truncation, and a
    * batch put under a name that a truncation deleted
    */
  def delete(path: String): Unit

  /**
    * Writes `path` from the bytes `write` puts to the stream it is given, replacing it, with the
    * guarantees of [[put]]. A storage that can stream to its destination doesn't hold the bytes
    * whole; the default collects them and calls [[put]]
    */
  def putStream(path: String)(write: java.io.OutputStream => Unit): Unit =
    val out = java.io.ByteArrayOutputStream()
    write(out)
    put(path, out.toByteArray)

  /**
    * [[put]] for a new file: only this call writes `path`, now or later. So a storage may send the
    * bytes again after a lost connection, whether the first ones landed or not. Never call it for a
    * name that another process, attempt, or later write may use, unless each of them writes the
    * same bytes and a put that lands after the file was deleted does no harm
    */
  def putNew(path: String, bytes: Array[Byte]): Unit = put(path, bytes)

  /** [[putStream]] for a new file, as [[putNew]] says. `write` runs once */
  def putNewStream(path: String)(write: java.io.OutputStream => Unit): Unit = putStream(path)(write)

  /** Removes every path of `paths` that exists, as [[delete]] does one by one */
  def deleteAll(paths: Seq[String]): Unit = paths.foreach(delete)

  /**
    * The size and last modification time of `path`, or None when nothing is there or the storage
    * can't tell. Garbage collection deletes only files whose time it knows
    */
  def info(path: String): Option[LogFileInfo] = None

  /**
    * Every path starting with `prefix`, sorted, with what [[info]] would tell of it. An object
    * store answers from one listing, so garbage collection needs no request per file; other
    * storages ask [[info]] only for the paths a caller reaches
    */
  def listInfo(prefix: String): Seq[(String, Option[LogFileInfo])] = list(
    prefix,
    limit = Int.MaxValue
  ).to(LazyList).map(p => p -> info(p))

  /**
    * The entries of [[listInfo]] that `keep` takes, in any order. Only those stay in memory once it
    * returns, so a caller that wants few files of a large folder doesn't hold the whole listing
    */
  def listInfoWhere(
      prefix: String
  )(keep: (String, Option[LogFileInfo]) => Boolean): Seq[(String, Option[LogFileInfo])] =
    listInfo(prefix).iterator.filter((p, i) => keep(p, i)).toIndexedSeq

  /**
    * Removes the storage's own files of writes that a killed process left unfinished, when they
    * were last written before `cutoffMillis`, and returns their names and sizes. No path names
    * them, so [[list]] leaves them out. An object store has none, since a put there has no
    * temporary file
    */
  def removeTemporary(cutoffMillis: Long): Seq[(String, Long)] = Nil

end LogStorage

/**
  * A request the store throttled (S3 `SlowDown`, HTTP 429 or 503): it may have landed, like any
  * `IOException`, and the store asks writers to slow down before they send it again
  */
class LogThrottledException(message: String, cause: Throwable)
    extends java.io.IOException(message, cause)

/** The size of a stored file and when it was last written, in epoch milliseconds */
case class LogFileInfo(size: Long, modifiedMillis: Long)

object LogStorage:
  /**
    * How old a file must be before garbage collection or log truncation may delete it. Readers rely
    * on it: a batch younger than this hasn't been deleted, so neither has any later one
    */
  val GraceMillis: Long = 3L * 24 * 3600 * 1000

  /**
    * Waits a random time below `maxMillis`, so writers that lost a race on one path don't retry in
    * step. Returns at once on Scala.js, which can't block
    */
  def jitter(maxMillis: Long): Unit =
    if maxMillis > 0 then
      CommitterCompat.sleep(scala.util.Random.nextLong(maxMillis))

  /** The first bound of the random wait after a throttled request, doubled for each later one */
  val ThrottleBackoffMillis: Long = 100L

  /** The longest bound of the wait after a throttled request */
  val ThrottleBackoffMaxMillis: Long = 2000L

  /** How many throttled tries a put waits out before throttling counts as a failed try */
  val ThrottledTries: Int = 6

  /** A random wait below the bound for the `n`th throttled try in a row (from 0) */
  private[lstore] def throttleWait(n: Int): Long =
    val bound = (ThrottleBackoffMillis << n.min(16)).min(ThrottleBackoffMaxMillis)
    scala.util.Random.nextLong(bound)

  /** The number a hint file at `path` holds as ASCII digits; None when missing or unreadable */
  def readNumber(storage: LogStorage, path: String): Option[Long] = storage
    .read(path)
    .map(b => String(b, "US-ASCII").trim)
    .filter(s => s.nonEmpty && s.length <= 18 && s.forall(_.isDigit))
    .map(_.toLong)

  /** Puts `n` as ASCII digits at `path`, a hint file */
  def putNumber(storage: LogStorage, path: String, n: Long): Unit = storage.put(
    path,
    n.toString.getBytes("US-ASCII")
  )

  /** The hint naming the latest root, so opening reads it instead of listing `roots/` */
  val rootHintPath: String = "roots/latest"

  /** Log names are fixed width so that listing order is seq order */
  def logPath(seq: Long): String =
    require(seq >= 0, s"seq must not be negative: ${seq}")
    f"log/${seq}%020d"

  /** Whether `path` was made by [[logPath]] */
  def isLogPath(path: String): Boolean =
    val digits = path.stripPrefix("log/")
    path.startsWith("log/") && digits.nonEmpty && digits.forall(_.isDigit)

  /** The seq of a path made by [[logPath]] */
  def seqOf(logPath: String): Long =
    val digits = logPath.stripPrefix("log/")
    if !logPath.startsWith("log/") || digits.isEmpty || !digits.forall(_.isDigit) then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Not a log path: ${logPath}")
    digits.toLong

  /** Root names are fixed width too, so the last one listed is the latest */
  def rootPath(seq: Long): String =
    require(seq >= 0, s"seq must not be negative: ${seq}")
    f"roots/${seq}%020d"

  /** The seq of a path made by [[rootPath]], or None for another path */
  def rootSeqOf(path: String): Option[Long] =
    val digits = path.stripPrefix("roots/")
    Option.when(path.startsWith("roots/") && digits.nonEmpty && digits.forall(_.isDigit))(
      digits.toLong
    )

  /**
    * Rejects paths that could leave the store's root, and names starting with `.`, which local
    * storage reserves for its temporary files
    */
  def checkPath(path: String): Unit =
    val bad =
      path.isEmpty || path.startsWith("/") || path.endsWith("/") || path.contains('\\') ||
        path.split('/').exists(p => p.isEmpty || p.startsWith("."))
    if bad then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Invalid log storage path: '${path}'")

  /** Rejects list prefixes that could leave the store's root */
  def checkPrefix(prefix: String): Unit =
    if prefix.nonEmpty then
      checkPath(prefix.stripSuffix("/") + "/x")

end LogStorage
