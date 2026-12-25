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

import wvlet.uni.cloud.storage.ObjectInfo
import wvlet.uni.cloud.storage.ObjectOutputStream
import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.cloud.storage.StorageErrorCode
import wvlet.uni.cloud.storage.StorageException
import wvlet.uni.http.HttpMethod
import wvlet.uni.rx.Rx

import scala.collection.immutable.TreeMap

/**
  * An [[ObjectStore]] in memory with the semantics L-Store relies on in S3, GCS, and Azure:
  * conditional creates and replaces, atomic puts, listings sorted by key that carry each object's
  * size and ISO-8601 time, and HEAD answers with an RFC 1123 time. It backs the tests of
  * [[ObjectLogStorage]] and runs on every platform.
  *
  * @param clock
  *   the modification time given to each put, in epoch milliseconds (second precision, as stores
  *   report in HEAD answers)
  * @param beforeRequest
  *   called with the request name (`get`, `head`, `put`, `putIfAbsent`, `putIfMatch`, `list`,
  *   `delete`) and the URI before each request, to add latency or throw a fault
  * @param afterWrite
  *   called after a write landed, before its answer: a throw here is a lost answer
  */
class MemoryObjectStore(
    clock: () => Long = () => System.currentTimeMillis(),
    var beforeRequest: (String, ObjectUri) => Unit = (_, _) => (),
    var afterWrite: (String, ObjectUri) => Unit = (_, _) => ()
) extends ObjectStore:
  private case class Stored(bytes: Array[Byte], version: Long, millis: Long)

  private var objects = TreeMap.empty[String, Stored]
  private var puts    = 0L
  private var counts  = Map.empty[String, Long]

  /** How many requests of each name were sent */
  def requests: Map[String, Long] = synchronized(counts)

  /** Clears [[requests]] */
  def resetRequests(): Unit = synchronized {
    counts = Map.empty
  }

  /** The keys stored, sorted */
  def keys: Seq[String] = synchronized(objects.keys.toSeq)

  /** Sets the modification time of `uri`, as if it had been written at `millis` */
  def setModified(uri: ObjectUri, millis: Long): Unit = synchronized {
    objects.get(key(uri)).foreach(s => objects = objects.updated(key(uri), s.copy(millis = millis)))
  }

  private def key(uri: ObjectUri): String = s"${uri.scheme}://${uri.bucket}/${uri.key}"

  private def request(name: String, uri: ObjectUri): Unit =
    synchronized {
      counts = counts.updated(name, counts.getOrElse(name, 0L) + 1)
    }
    beforeRequest(name, uri)

  private def store(uri: ObjectUri, content: Array[Byte]): String =
    puts += 1
    objects = objects.updated(key(uri), Stored(content.clone(), puts, clock()))
    puts.toString

  private def notFound(uri: ObjectUri): StorageException = StorageException(
    StorageErrorCode.NoSuchKey,
    s"${uri}: not found",
    Some(404)
  )

  private def infoOf(uri: ObjectUri, s: Stored, time: String): ObjectInfo = ObjectInfo(
    uri,
    s.bytes.length.toLong,
    etag = Some(s"\"${s.version}\""),
    lastModified = Some(time),
    version = Some(s.version.toString)
  )

  override def head(uri: ObjectUri): Option[ObjectInfo] =
    request("head", uri)
    synchronized(objects.get(key(uri))).map(s =>
      infoOf(uri, s, MemoryObjectStore.rfc1123(s.millis))
    )

  override def get(uri: ObjectUri): Array[Byte] =
    request("get", uri)
    synchronized(objects.get(key(uri))).map(_.bytes.clone()).getOrElse(throw notFound(uri))

  override def getRange(uri: ObjectUri, offset: Long, length: Long): Array[Byte] =
    request("getRange", uri)
    val b = synchronized(objects.get(key(uri))).map(_.bytes).getOrElse(throw notFound(uri))
    b.slice(offset.toInt, (offset + length).min(b.length.toLong).toInt)

  override def put(uri: ObjectUri, content: Array[Byte], contentType: String): Unit =
    request("put", uri)
    synchronized(store(uri, content))
    afterWrite("put", uri)

  override def putIfAbsent(
      uri: ObjectUri,
      content: Array[Byte],
      contentType: String
  ): Option[String] =
    request("putIfAbsent", uri)
    val created = synchronized {
      Option.when(!objects.contains(key(uri)))(store(uri, content))
    }
    if created.isDefined then
      afterWrite("putIfAbsent", uri)
    created

  override def putIfMatch(
      uri: ObjectUri,
      content: Array[Byte],
      version: String,
      contentType: String
  ): Option[String] =
    request("putIfMatch", uri)
    val replaced = synchronized {
      Option.when(objects.get(key(uri)).exists(_.version.toString == version))(store(uri, content))
    }
    if replaced.isDefined then
      afterWrite("putIfMatch", uri)
    replaced

  override def list(uri: ObjectUri, recursive: Boolean): Seq[ObjectInfo] =
    request("list", uri)
    val prefix   = key(uri)
    val snapshot = synchronized(objects)
    val found    =
      snapshot
        .iteratorFrom(prefix)
        .takeWhile(_._1.startsWith(prefix))
        .map { (k, s) =>
          val o = uri.copy(key = uri.key + k.substring(prefix.length))
          infoOf(o, s, MemoryObjectStore.iso(s.millis))
        }
        .toSeq
    if recursive then
      found
    else
      // One directory entry per key group at the next `/`
      val (dirs, files) = found.partition(_.uri.key.substring(uri.key.length).contains('/'))
      files ++
        dirs
          .map(o =>
            val rest = o.uri.key.substring(uri.key.length)
            uri.copy(key = uri.key + rest.substring(0, rest.indexOf('/') + 1))
          )
          .distinct
          .map(d => ObjectInfo(d, 0L, isDirectory = true))

  override def delete(uri: ObjectUri): Unit =
    request("delete", uri)
    synchronized {
      objects = objects - key(uri)
    }

  override def newOutputStream(uri: ObjectUri, contentType: String): ObjectOutputStream =
    val self = this
    new ObjectOutputStream:
      private val buf                                              = java.io.ByteArrayOutputStream()
      private var aborted                                          = false
      override def write(b: Int): Unit                             = buf.write(b)
      override def write(b: Array[Byte], off: Int, len: Int): Unit = buf.write(b, off, len)
      override def abort(): Unit                                   = aborted = true
      override def close(): Unit                                   =
        if !aborted then
          self.put(uri, buf.toByteArray, contentType)

  override def presign(uri: ObjectUri, method: HttpMethod, expiresSeconds: Long): String =
    throw UnsupportedOperationException("An in-memory store has no URLs")

  override def headAsync(uri: ObjectUri): Rx[Option[ObjectInfo]] = Rx.single(head(uri))
  override def getAsync(uri: ObjectUri): Rx[Array[Byte]]         = Rx.single(get(uri))
  override def getRangeAsync(uri: ObjectUri, offset: Long, length: Long): Rx[Array[Byte]] = Rx
    .single(getRange(uri, offset, length))

  override def putAsync(uri: ObjectUri, content: Array[Byte], contentType: String): Rx[Unit] = Rx
    .single(put(uri, content, contentType))

  override def putIfAbsentAsync(
      uri: ObjectUri,
      content: Array[Byte],
      contentType: String
  ): Rx[Option[String]] = Rx.single(putIfAbsent(uri, content, contentType))

  override def putIfMatchAsync(
      uri: ObjectUri,
      content: Array[Byte],
      version: String,
      contentType: String
  ): Rx[Option[String]] = Rx.single(putIfMatch(uri, content, version, contentType))

  override def listAsync(uri: ObjectUri, recursive: Boolean): Rx[Seq[ObjectInfo]] = Rx.single(
    list(uri, recursive)
  )

  override def deleteAsync(uri: ObjectUri): Rx[Unit] = Rx.single(delete(uri))

end MemoryObjectStore

object MemoryObjectStore:
  private val days   = Seq("Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed")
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

  // (year, month, day, hour, minute, second, millis) of epoch milliseconds, in UTC
  private def civil(millis: Long): (Int, Int, Int, Int, Int, Int, Int) =
    val day = Math.floorDiv(millis, 86400000L)
    val ms  = Math.floorMod(millis, 86400000L)
    val z   = day + 719468
    val era = Math.floorDiv(z, 146097L)
    val doe = z - era * 146097
    val yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365
    val doy = doe - (365 * yoe + yoe / 4 - yoe / 100)
    val mp  = (5 * doy + 2) / 153
    val d   = (doy - (153 * mp + 2) / 5 + 1).toInt
    val m   =
      (
        if mp < 10 then
          mp + 3
        else
          mp - 9
      ).toInt
    val y = (
      yoe + era * 400 + (
        if m <= 2 then
          1
        else
          0
      )
    ).toInt
    val secs = (ms / 1000).toInt
    (y, m, d, secs / 3600, secs / 60 % 60, secs % 60, (ms % 1000).toInt)

  private def pad(n: Int, w: Int): String = n.toString.reverse.padTo(w, '0').reverse

  /** `2026-12-05T10:11:12.345Z`, as listings send times */
  def iso(millis: Long): String =
    val (y, m, d, h, mi, s, ms) = civil(millis)
    s"${pad(y, 4)}-${pad(m, 2)}-${pad(d, 2)}T${pad(h, 2)}:${pad(mi, 2)}:${pad(s, 2)}.${pad(ms, 3)}Z"

  /** `Sat, 05 Dec 2026 10:11:12 GMT`, as HEAD answers send times (whole seconds) */
  def rfc1123(millis: Long): String =
    val (y, m, d, h, mi, s, _) = civil(millis)
    val dow                    = days(Math.floorMod(Math.floorDiv(millis, 86400000L), 7L).toInt)
    s"${dow}, ${pad(d, 2)} ${months(m - 1)} ${pad(y, 4)} ${pad(h, 2)}:${pad(mi, 2)}:${pad(
        s,
        2
      )} GMT"

end MemoryObjectStore
