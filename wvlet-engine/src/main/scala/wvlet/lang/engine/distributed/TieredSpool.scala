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

import wvlet.lang.api.StatusCode

/**
  * One tier of a [[TieredSpool]]: a spool opened on its first page (`open`), which takes pages
  * until it holds `capacityBytes`
  */
final case class SpoolTier(name: String, capacityBytes: Long, open: () => ExchangeSpool)

/**
  * A spool over tiers in order, such as local disk and then the object store
  * (`design/distributed.md`, Backpressure and spill): each page goes to the first tier with room
  * for it, or the last tier. A page's location names its tier, so reads go back to it. For
  * [[ExchangeBuffer]] it is one spool, below its memory.
  */
final class TieredSpool(tiers: IndexedSeq[SpoolTier]) extends ExchangeSpool:
  require(tiers.nonEmpty, "A tiered spool needs a tier")

  private val spools = new Array[ExchangeSpool](tiers.size)

  private def spool(i: Int): ExchangeSpool = synchronized {
    if spools(i) == null then
      spools(i) = tiers(i).open()
    spools(i)
  }

  private def opened: Seq[ExchangeSpool] = synchronized(spools.toSeq.filter(_ != null))

  /** Bytes written to each tier, by tier name */
  def tierBytes: Seq[(String, Long)] = synchronized(
    tiers.indices.map(i => tiers(i).name -> Option(spools(i)).map(_.bytesWritten).getOrElse(0L))
  )

  def bytesWritten: Long = opened.map(_.bytesWritten).sum

  def write(page: ExchangePage): SpoolLocation =
    var i = 0
    while i < tiers.size - 1 &&
      Option(synchronized(spools(i))).map(_.bytesWritten).getOrElse(0L) + page.size >
        tiers(i).capacityBytes
    do
      i += 1
    spool(i).write(page).copy(tier = i)

  def read(loc: SpoolLocation): ExchangePage = spool(loc.tier).read(loc.copy(tier = 0))

  def flush(): Unit = opened.foreach(_.flush())

  def writeIndex(index: SpoolIndex): Unit =
    // The index codec has no tier yet: only a spool of one tier is a recovery point
    if index.entries.exists(_.location.tier != 0) then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException("A spool index of pages in more than one tier is not supported yet")
    spool(0).writeIndex(index)

  def delete(): Unit = opened.foreach(_.delete())

end TieredSpool
