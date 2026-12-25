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

import wvlet.uni.cloud.storage.ObjectInfo
import wvlet.uni.cloud.storage.ObjectOutputStream
import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.http.HttpMethod
import wvlet.uni.rx.Rx

import java.util.concurrent.atomic.AtomicLong

/**
  * Object store requests by price class, as S3 bills them: PUT-class (PUT, conditional PUT, LIST),
  * GET-class (GET, ranged GET, HEAD), and DELETE (free), with the bytes sent and received
  */
final case class StoreRequests(
    puts: Long = 0,
    lists: Long = 0,
    gets: Long = 0,
    deletes: Long = 0,
    bytesUp: Long = 0,
    bytesDown: Long = 0
):
  def -(o: StoreRequests): StoreRequests = StoreRequests(
    puts - o.puts,
    lists - o.lists,
    gets - o.gets,
    deletes - o.deletes,
    bytesUp - o.bytesUp,
    bytesDown - o.bytesDown
  )

  /** Counters by name, for benchmarks */
  def counters: Seq[(String, Long)] = Seq(
    "store_puts"       -> puts,
    "store_lists"      -> lists,
    "store_gets"       -> gets,
    "store_deletes"    -> deletes,
    "store_bytes_up"   -> bytesUp,
    "store_bytes_down" -> bytesDown
  )

end StoreRequests

/**
  * Request and transfer prices of an object store tier, in USD: per 1,000 PUT-class and GET-class
  * requests, and per GB uploaded and retrieved
  */
final case class StorePrices(
    name: String,
    putPer1000: Double,
    getPer1000: Double,
    uploadPerGB: Double,
    retrievalPerGB: Double
):
  /** What `r` costs */
  def cost(r: StoreRequests): Double =
    (r.puts + r.lists) * putPer1000 / 1000 + r.gets * getPer1000 / 1000 +
      r.bytesUp * uploadPerGB / StorePrices.GB + r.bytesDown * retrievalPerGB / StorePrices.GB

  /**
    * The largest gap between two byte ranges of one object for which reading them in one GET, gap
    * included, costs no more than two GETs. Unbounded when retrieval is free
    */
  def mergeGapBytes: Long =
    if retrievalPerGB <= 0 then
      Long.MaxValue
    else
      (getPer1000 / 1000 / retrievalPerGB * StorePrices.GB).toLong

  /**
    * The PUT requests of an attempt writing `bytes` in segments of `segmentBytes`: its segments,
    * its index, and its commit marker
    */
  def attemptPuts(bytes: Long, segmentBytes: Int): Long =
    (bytes + segmentBytes - 1) / segmentBytes + 2

end StorePrices

object StorePrices:
  private val GB = 1024.0 * 1024 * 1024

  /** S3 Standard, us-east-1: transfer within the region is free */
  val S3Standard = StorePrices("s3", 0.005, 0.0004, 0, 0)

  /** S3 Express One Zone, us-east-1 (prices since 2025-04-10) */
  val S3Express = StorePrices("s3-express", 0.00113, 0.00003, 0.0032, 0.0006)

/** `underlying`, counting each request ([[StoreRequests]]) */
final class CountingObjectStore(val underlying: ObjectStore) extends ObjectStore:
  private val puts      = AtomicLong()
  private val lists     = AtomicLong()
  private val gets      = AtomicLong()
  private val deletes   = AtomicLong()
  private val bytesUp   = AtomicLong()
  private val bytesDown = AtomicLong()

  /** The requests sent so far */
  def requests: StoreRequests = StoreRequests(
    puts.get,
    lists.get,
    gets.get,
    deletes.get,
    bytesUp.get,
    bytesDown.get
  )

  private def put(n: Int): Unit =
    puts.incrementAndGet()
    bytesUp.addAndGet(n)

  private def got(bytes: Array[Byte]): Array[Byte] =
    gets.incrementAndGet()
    bytesDown.addAndGet(bytes.length)
    bytes

  override def head(uri: ObjectUri): Option[ObjectInfo] =
    gets.incrementAndGet()
    underlying.head(uri)

  override def get(uri: ObjectUri): Array[Byte] = got(underlying.get(uri))

  override def getRange(uri: ObjectUri, offset: Long, length: Long): Array[Byte] = got(
    underlying.getRange(uri, offset, length)
  )

  override def put(uri: ObjectUri, content: Array[Byte], contentType: String): Unit =
    put(content.length)
    underlying.put(uri, content, contentType)

  override def putIfAbsent(
      uri: ObjectUri,
      content: Array[Byte],
      contentType: String
  ): Option[String] =
    put(content.length)
    underlying.putIfAbsent(uri, content, contentType)

  override def putIfMatch(
      uri: ObjectUri,
      content: Array[Byte],
      version: String,
      contentType: String
  ): Option[String] =
    put(content.length)
    underlying.putIfMatch(uri, content, version, contentType)

  override def list(uri: ObjectUri, recursive: Boolean): Seq[ObjectInfo] =
    lists.incrementAndGet()
    underlying.list(uri, recursive)

  override def delete(uri: ObjectUri): Unit =
    deletes.incrementAndGet()
    underlying.delete(uri)

  override def newOutputStream(uri: ObjectUri, contentType: String): ObjectOutputStream =
    puts.incrementAndGet()
    underlying.newOutputStream(uri, contentType)

  override def presign(uri: ObjectUri, method: HttpMethod, expiresSeconds: Long): String =
    underlying.presign(uri, method, expiresSeconds)

  override def headAsync(uri: ObjectUri): Rx[Option[ObjectInfo]] =
    gets.incrementAndGet()
    underlying.headAsync(uri)

  override def getAsync(uri: ObjectUri): Rx[Array[Byte]] = underlying.getAsync(uri).map(got)

  override def getRangeAsync(uri: ObjectUri, offset: Long, length: Long): Rx[Array[Byte]] =
    underlying.getRangeAsync(uri, offset, length).map(got)

  override def putAsync(uri: ObjectUri, content: Array[Byte], contentType: String): Rx[Unit] =
    put(content.length)
    underlying.putAsync(uri, content, contentType)

  override def putIfAbsentAsync(
      uri: ObjectUri,
      content: Array[Byte],
      contentType: String
  ): Rx[Option[String]] =
    put(content.length)
    underlying.putIfAbsentAsync(uri, content, contentType)

  override def putIfMatchAsync(
      uri: ObjectUri,
      content: Array[Byte],
      version: String,
      contentType: String
  ): Rx[Option[String]] =
    put(content.length)
    underlying.putIfMatchAsync(uri, content, version, contentType)

  override def listAsync(uri: ObjectUri, recursive: Boolean): Rx[Seq[ObjectInfo]] =
    lists.incrementAndGet()
    underlying.listAsync(uri, recursive)

  override def deleteAsync(uri: ObjectUri): Rx[Unit] =
    deletes.incrementAndGet()
    underlying.deleteAsync(uri)

end CountingObjectStore
