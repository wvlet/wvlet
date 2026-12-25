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
package wvlet.lang.cdpbench

import scala.collection.mutable.ArrayBuffer

/**
  * A version of a catalog product, as a row of `products`: every column as of `updatedSec`.
  * `listPrice` is in USD cents
  */
case class CdpProduct(
    productId: String,
    category: String,
    brand: String,
    priceTier: String,
    listPrice: Long,
    currency: String,
    updatedSec: Long,
    receivedSec: Long
)

/**
  * A line of an order, as a row of `order_lines`. The order is its `purchase` event (`orderId` is
  * the event id); `unitPrice` is the list price at the order time in the order's currency
  */
case class CdpOrderLine(
    orderId: String,
    lineNo: Int,
    productId: String,
    quantity: Int,
    unitPrice: Double,
    receivedSec: Long
)

/**
  * A status change of an order, as a row of `order_updates`: `cancelled` for the whole order
  * (`lineNo` 0) or `returned` for one line
  */
case class CdpOrderUpdate(
    orderId: String,
    lineNo: Int,
    status: String,
    updatedSec: Long,
    receivedSec: Long
)

/** A version of a campaign's metadata, as a row of `campaigns` */
case class CdpCampaign(
    campaignId: String,
    channel: String,
    objective: String,
    category: String,
    updatedSec: Long,
    receivedSec: Long
)

/** An order as the generator draws it: its purchase event, true time, and the session's views */
case class CdpOrder(eventId: String, eventSec: Long, products: IndexedSeq[String])

/**
  * The generator's data that isn't keyed by one customer: the product catalog, campaign metadata,
  * and the lines and status changes of orders. The catalog and campaigns draw from a stream per
  * product and campaign, so they don't depend on the people generated; order rows draw from a
  * stream per person of their own, so they move no other value of the person.
  *
  * @param firstSend
  *   the first weekly send at a weekday (0 = Monday) and UTC hour at or after the history start
  */
class CdpGenReference(params: CdpGenParams, firstSend: (Int, Int) => Long):
  import CdpGen.*
  import CdpGenReference.*

  private val origin     = params.originSec
  private val horizonEnd = origin + params.horizonSec
  private val histStart  = origin - HistoryDays * 86400L

  /**
    * The lines and status changes of a person's orders, from a stream of their own so that they
    * move no other value. The first line is the product the purchase event carries, then up to
    * three more of the session's viewed products, each at its list price at the order time. Lines
    * arrive from the order system with their own delay; a status change is kept only when it
    * happens before the end of the horizon
    */
  def orderRows(
      p: Long,
      market: Market,
      orders: Seq[CdpOrder],
      lines: ArrayBuffer[CdpOrderLine],
      updates: ArrayBuffer[CdpOrderUpdate],
      stats: CdpGenStats
  ): Unit =
    val o                   = CdpRandom.forKey(params.seed, 13, p)
    def updateDelay(): Long =
      if o.bernoulli(LateUpdateShare) then
        3600L + o.nextLong(23 * 3600L)
      else
        1 + o.nextLong(120)
    orders.foreach { order =>
      val others = order.products.tail.distinct.filter(_ != order.products.head)
      val extra  = math.min(o.nextInt(MaxExtraLines + 1), others.size)
      val picked = order.products.head +: others.take(extra)
      picked
        .zipWithIndex
        .foreach { (product, i) =>
          val delay =
            if o.bernoulli(OrderLineFastShare) then
              60 + o.nextLong(840)
            else
              3600L + o.nextLong(5 * 3600L)
          lines +=
            CdpOrderLine(
              order.eventId,
              i + 1,
              product,
              1 + o.geometric(ExtraQuantityMean),
              localPrice(listPriceAt(product, order.eventSec), market),
              order.eventSec + delay
            )
        }
      val cancelled                                         = o.bernoulli(OrderCancelShare)
      var returned                                          = 0
      def update(line: Int, status: String, at: Long): Unit =
        if at < horizonEnd then
          updates += CdpOrderUpdate(order.eventId, line, status, at, at + updateDelay())
      if cancelled then
        update(0, "cancelled", order.eventSec + 600 + o.nextLong(86400L))
      else
        picked
          .indices
          .foreach { i =>
            if o.bernoulli(LineReturnShare) then
              returned += 1
              update(i + 1, "returned", order.eventSec + (3 + o.nextLong(28)) * 86400L)
          }
      stats.addOrder(picked.size, cancelled, returned)
    }

  end orderRows

  private def localPrice(cents: Long, m: Market): Double =
    val v = cents / 100.0 * m.perUsd
    if m.currency == "JPY" then
      StrictMath.rint(v)
    else
      StrictMath.rint(v * 100) / 100

  /**
    * The product catalog: a first version of every product before the history, then
    * recategorizations and price changes over the history and the horizon. Each product draws from
    * its own stream, so the catalog doesn't depend on the people generated. Each row holds every
    * column as of its time; most arrive within two minutes, some hours late
    */
  lazy val catalog: IndexedSeq[CdpProduct] = versionsOf.iterator.drop(1).flatten.toIndexedSeq

  // The versions of each product by product number (1-based), in time order
  private lazy val versionsOf: Array[IndexedSeq[CdpProduct]] =
    Array.tabulate(Products + 1)(n =>
      if n == 0 then
        IndexedSeq.empty
      else
        productVersions(n)
    )

  private def productVersions(n: Int): IndexedSeq[CdpProduct] =
    val r        = CdpRandom.forKey(params.seed, 14, n)
    val id       = s"sku-${n}"
    var category = r.pick(CategoryWeights)
    val brand    = f"b${r.nextInt(Brands)}%03d"
    val mu       = StrictMath.log(CategoryMeanUsd(category)) - PriceSigma * PriceSigma / 2
    var price = math.max(MinPriceCents, StrictMath.rint(100 * r.lognormal(mu, PriceSigma)).toLong)
    def delay(): Long =
      if r.bernoulli(LateUpdateShare) then
        3600L + r.nextLong(23 * 3600L)
      else
        1 + r.nextLong(120)
    def row(t: Long, received: Long) = CdpProduct(
      id,
      Categories(category),
      brand,
      priceTier(price),
      price,
      "USD",
      t,
      received
    )
    val first   = histStart - CatalogLeadDays * 86400L
    val out     = ArrayBuffer(row(first, first))
    val weeks   = (horizonEnd - histStart) / (7 * 86400.0)
    val changes = (
      Seq.fill(r.poisson(RecategorizationsPerWeek * weeks))(true) ++
        Seq.fill(r.poisson(RepricesPerWeek * weeks))(false)
    ).map(recat => (histStart + r.nextLong(horizonEnd - histStart), recat)).sortBy(_._1)
    changes.foreach { (t, recat) =>
      if recat then
        category = (category + 1 + r.nextInt(Categories.size - 1)) % Categories.size
      else
        price = math.max(
          MinPriceCents,
          StrictMath.rint(price * (0.7 + 0.5 * r.nextDouble())).toLong
        )
      out += row(t, t + delay())
    }
    out.toIndexedSeq

  end productVersions

  /** The list price in USD cents of a product at a time, by the versions' own times */
  def listPriceAt(productId: String, t: Long): Long =
    val vs = versionsOf(productId.stripPrefix("sku-").toInt)
    vs.findLast(_.updatedSec <= t).getOrElse(vs.head).listPrice

  /**
    * Campaign metadata: each week's email and push sends go to one of the week's campaigns. A
    * campaign's row arrives days before its sends, but some arrive after the first sends, and some
    * campaigns are relabeled with another objective later. Each campaign draws from its own stream
    */
  lazy val campaigns: IndexedSeq[CdpCampaign] =
    def weekly(channel: Int, dow: Int, hour: Int, perWeek: Int): IndexedSeq[CdpCampaign] =
      val name = Channels(channel)
      val b    = ArrayBuffer.empty[CdpCampaign]
      var c    = firstSend(dow, hour)
      while c < horizonEnd do
        (0 until perWeek).foreach { k =>
          val id        = campaignId(name, c, k)
          val r         = CdpRandom.forKey(params.seed, 15, (c / 86400L) * 16 + channel * 8 + k)
          var objective = r.pick(ObjectiveWeights)
          val category  =
            if Objectives(objective) == "newsletter" then
              null
            else
              Categories(r.pick(CategoryWeights))
          val created  = c - 2 * 86400L - r.nextLong(3 * 86400L)
          val received =
            if r.bernoulli(LateCampaignShare) then
              c + 60 + r.nextLong(86400L)
            else
              created + 1 + r.nextLong(120)
          b += CdpCampaign(id, name, Objectives(objective), category, created, received)
          if r.bernoulli(CampaignRelabelShare) then
            objective = (objective + 1 + r.nextInt(Objectives.size - 1)) % Objectives.size
            val t = c + 86400L + r.nextLong(2 * 86400L)
            if t < horizonEnd then
              b +=
                CdpCampaign(id, name, Objectives(objective), category, t, t + 1 + r.nextLong(120))
        }
        c += 7 * 86400L
      end while
      b.toIndexedSeq
    end weekly
    weekly(0, EmailCampaignDow, EmailCampaignHour, EmailCampaignsPerWeek) ++
      weekly(1, PushCampaignDow, PushCampaignHour, PushCampaignsPerWeek)

  end campaigns

  // A campaign is named by its channel, the date of its weekly send, and its number that week
  def campaignId(channel: String, weekStart: Long, k: Int): String =
    s"${channel}-${java.time.LocalDate.ofEpochDay(Math.floorDiv(weekStart, 86400L))}-${k + 1}"

end CdpGenReference

object CdpGenReference:
  // Orders (assumptions)
  val MaxExtraLines: Int         = 3
  val ExtraQuantityMean: Double  = 0.2
  val OrderLineFastShare: Double = 0.9
  val OrderCancelShare: Double   = 0.02
  val LineReturnShare: Double    = 0.10

  // Campaigns (assumptions)
  val Channels: IndexedSeq[String]         = IndexedSeq("email", "push")
  val EmailCampaignsPerWeek: Int           = 3
  val PushCampaignsPerWeek: Int            = 2
  val Objectives: IndexedSeq[String]       = IndexedSeq("promo", "newsletter", "winback", "launch")
  val ObjectiveWeights: IndexedSeq[Double] = IndexedSeq(0.4, 0.3, 0.15, 0.15)
  val LateCampaignShare: Double            = 0.1
  val CampaignRelabelShare: Double         = 0.1

  // The catalog (assumptions): categories with Zipf-like popularity and a mean price each
  val Categories: IndexedSeq[String] = IndexedSeq(
    "apparel",
    "shoes",
    "accessories",
    "beauty",
    "electronics",
    "computers",
    "phones",
    "home",
    "kitchen",
    "furniture",
    "garden",
    "outdoor",
    "sports",
    "toys",
    "books",
    "music",
    "grocery",
    "pets",
    "baby",
    "health"
  )

  val CategoryWeights: IndexedSeq[Double] = Categories.indices.map(i => 1.0 / (i + 2))
  val CategoryMeanUsd: IndexedSeq[Double] = IndexedSeq(
    40.0, 70.0, 30.0, 25.0, 150.0, 600.0, 400.0, 50.0, 35.0, 300.0, 45.0, 90.0, 60.0, 30.0, 15.0,
    15.0, 8.0, 25.0, 30.0, 20.0
  )

  val Brands: Int                      = 500
  val PriceSigma: Double               = 0.6
  val MinPriceCents: Long              = 99
  val CatalogLeadDays: Int             = 30
  val RecategorizationsPerWeek: Double = 0.01
  val RepricesPerWeek: Double          = 0.05

  /** The price tier of a list price in USD cents */
  def priceTier(cents: Long): String =
    if cents < 2_000 then
      "low"
    else if cents < 10_000 then
      "mid"
    else
      "high"

end CdpGenReference
