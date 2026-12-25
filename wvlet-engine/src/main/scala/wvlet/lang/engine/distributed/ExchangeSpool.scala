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

/** How far an exchange's pages survive losses (`design/distributed.md`, Durability levels) */
enum ExchangeDurability:
  /** Memory, overflowing to a spool; an ack releases a page everywhere */
  case None

  /** Every page also written behind to the producer's local disk; an ack releases memory only */
  case Local

  /** Every page also written behind to the object store; an ack releases memory only */
  case Durable

/**
  * Where a spool holds a page: its segment (0 for a single file), byte offset, and length, and for
  * a [[TieredSpool]], the tier (0 otherwise)
  */
final case class SpoolLocation(segment: Int, offset: Long, length: Int, tier: Int = 0)

/**
  * The spool of one producer attempt: its pages appended to one data file (or a series of segment
  * objects), read back by location. One thread appends; any thread may read a page written before
  */
trait ExchangeSpool:
  /** Append `page`, returning where it lies */
  def write(page: ExchangePage): SpoolLocation

  /** The page at `loc`, checked as [[ExchangePage.read]] does */
  def read(loc: SpoolLocation): ExchangePage

  /**
    * The pages at `locs`, in order. A spool of remote objects may read pages at most
    * `mergeGapBytes` apart in one request
    */
  def readAll(locs: IndexedSeq[SpoolLocation], mergeGapBytes: Long): IndexedSeq[ExchangePage] = locs
    .map(read)

  /** Bytes appended so far */
  def bytesWritten: Long

  /** Make every appended page durable (flush a file, upload a pending segment) */
  def flush(): Unit

  /** Flush, then write the bucket offset index of a finished attempt next to its pages */
  def writeIndex(index: SpoolIndex): Unit

  /** Delete the spool's data. Idempotent */
  def delete(): Unit
