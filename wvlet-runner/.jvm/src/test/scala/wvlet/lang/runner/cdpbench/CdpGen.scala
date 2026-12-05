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
package wvlet.lang.runner.cdpbench

import java.time.LocalDateTime
import java.time.ZoneOffset
import scala.collection.mutable.ArrayBuffer

/** A known customer of the CRM snapshot, as a row of `customers` */
case class CdpCustomer(
    customerId: String,
    email: String,
    phone: String,
    country: String,
    timeZone: String,
    signupChannel: String,
    lifecycleStage: String,
    emailOptIn: Boolean,
    pushOptIn: Boolean,
    createdSec: Long
)

/**
  * One delivery of an event, as a row of `snapshot_events` or `stream_events`. Null strings are
  * null fields
  */
case class CdpEvent(
    eventId: String,
    anonymousId: String,
    customerId: String,
    sessionId: String,
    source: String,
    eventType: String,
    productId: String,
    amount: Option[Double],
    currency: String,
    eventSec: Long,
    receivedSec: Long
)

/** Hidden ground truth: the person behind an identity key, as a row of `truth/identities` */
case class CdpIdentity(keyType: String, keyValue: String, personId: String)

/** The rows of a range of people, in person order */
case class CdpRows(
    customers: IndexedSeq[CdpCustomer],
    snapshot: IndexedSeq[CdpEvent],
    stream: IndexedSeq[CdpEvent],
    identities: IndexedSeq[CdpIdentity],
    stats: CdpGenStats
)

/**
  * Parameters of a generated cdp-bench dataset. Everything that changes a generated value is here
  * or in [[CdpGen.Version]], and the fixture ID names it.
  *
  * @param scaleFactor
  *   1.0 is 1M people and about 10M historical events
  * @param streamEventsPerDay
  *   behavioural events arriving per day during the horizon; by default the history's daily rate.
  *   Messages follow their campaign schedule on top
  */
case class CdpGenParams(
    scaleFactor: Double,
    seed: Long = 1L,
    streamEventsPerDay: Option[Long] = None,
    horizonDays: Int = CdpGen.DefaultHorizonDays
):
  require(scaleFactor > 0, s"scale factor must be positive: ${scaleFactor}")
  require(horizonDays > 0, s"horizon must be at least one day: ${horizonDays}")

  def people: Long = math.max(1L, math.round(scaleFactor * CdpGen.PeoplePerScaleFactor))

  def eventsPerDay: Long = streamEventsPerDay.getOrElse(
    math.round(people * CdpGen.HistorySessionEventsPerPerson / CdpGen.HistoryDays)
  )

  def scaleText: String = java.math.BigDecimal.valueOf(scaleFactor).stripTrailingZeros.toPlainString

  /**
    * `cdp-bench-sf<n>@g<version>-s<seed>`, with `-r<events per day>` and `-h<days>` when they
    * aren't the defaults
    */
  def fixtureId: String =
    val rate = streamEventsPerDay.map(r => s"-r${r}").getOrElse("")
    val h    =
      if horizonDays == CdpGen.DefaultHorizonDays then
        ""
      else
        s"-h${horizonDays}"
    s"cdp-bench-sf${scaleText}@g${CdpGen.Version}-s${seed}${rate}${h}"

  def originSec: Long  = CdpGen.Origin.toEpochSecond(ZoneOffset.UTC)
  def horizonSec: Long = horizonDays * 86400L
  def blocks: Int      = ((people + CdpGen.BlockPeople - 1) / CdpGen.BlockPeople).toInt

  /** The people of block `b` */
  def blockRange(b: Int): (Long, Long) =
    val from = b.toLong * CdpGen.BlockPeople
    (from, math.min(people, from + CdpGen.BlockPeople))

  def withScaleFactor(sf: Double): CdpGenParams     = copy(scaleFactor = sf)
  def withSeed(s: Long): CdpGenParams               = copy(seed = s)
  def withStreamEventsPerDay(n: Long): CdpGenParams = copy(streamEventsPerDay = Some(n))
  def noStreamEventsPerDay(): CdpGenParams          = copy(streamEventsPerDay = None)
  def withHorizonDays(days: Int): CdpGenParams      = copy(horizonDays = days)
  def dataDirIn(root: String): java.nio.file.Path   = java
    .nio
    .file
    .Paths
    .get(root, s"cdp-bench-sf${scaleText}")

end CdpGenParams

/**
  * A deterministic generator of cdp-bench datasets: people behind identity keys, their CRM records,
  * behavioural sessions and messages over a history and a horizon, and the arrival of every event.
  *
  * Each person draws from a random stream seeded by (seed, person), and outage windows and
  * campaigns from streams seeded by the seed alone, so a range of people generates on its own and
  * equals the same range of a whole run. Random draws use SplitMix64 and `StrictMath`, so values
  * don't depend on the JVM or the machine.
  *
  * The arrival model doesn't know the clock: each event gets an event time and then deliveries at
  * event time + delay, so one stream replays at any batch interval. Rates are documented in
  * [[CdpGenTargets]].
  */
class CdpGen(val params: CdpGenParams):
  import CdpGen.*

  private val origin     = params.originSec
  private val historyEnd = origin
  private val horizonEnd = origin + params.horizonSec
  private val histStart  = origin - HistoryDays * 86400L

  // Expected sessions of a person with activity weight 1
  private val histSessions   = HistorySessionEventsPerPerson / MeanEventsPerSession
  private val streamSessions =
    params.eventsPerDay.toDouble * params.horizonDays / params.people / MeanEventsPerSession

  /** Windows [start, end) in which no delivery arrives; held deliveries arrive after the end */
  val outages: IndexedSeq[(Long, Long)] =
    val r = CdpRandom.forKey(params.seed, 3, 0)
    val n = math.max(1, math.round(params.horizonDays * OutagesPerWeek / 7.0).toInt)
    (0 until n)
      .map { _ =>
        val start = origin + r.nextLong(params.horizonSec - 3 * 3600L)
        start -> (start + 60L * (20 + r.nextLong(101)))
      }
      .sortBy(_._1)

  private def release(t: Long, r: CdpRandom): Long =
    outages.find((s, e) => t >= s && t < e) match
      case Some((_, e)) =>
        e + r.nextLong(120)
      case None =>
        t

  // A bijection of 64-bit values, so keys of different people never collide
  private val salt                     = CdpRandom.mix(params.seed ^ 0x5bd1e995L)
  private def key(x: Long): String     = f"${CdpRandom.mix(x ^ salt)}%016x"
  private def phoneOf(p: Long): String =
    // An affine bijection on 10 digits; +999 is no assigned country code
    val n = Math.floorMod(p * 7_919_843_323L + (salt & 0xffffffL), 10_000_000_000L)
    f"+999-${n}%010d"

  /** The rows of people [from, until) */
  def generate(from: Long, until: Long): CdpRows =
    val customers  = ArrayBuffer.empty[CdpCustomer]
    val snapshot   = ArrayBuffer.empty[CdpEvent]
    val stream     = ArrayBuffer.empty[CdpEvent]
    val identities = ArrayBuffer.empty[CdpIdentity]
    val stats      = CdpGenStats(params)
    var p          = from
    while p < until do
      person(p, customers, snapshot, stream, identities, stats)
      p += 1
    CdpRows(
      customers.toIndexedSeq,
      snapshot.toIndexedSeq,
      stream.toIndexedSeq,
      identities.toIndexedSeq,
      stats
    )

  /** The rows of block `b` */
  def block(b: Int): CdpRows =
    val (from, until) = params.blockRange(b)
    generate(from, until)

  private case class Device(anonymousId: String, source: String, loginSec: Long):
    def mobile: Boolean = source != "web"

  // One event before its deliveries are drawn; `batchedAt` >= 0 delivers a mobile batch then
  private case class Raw(
      eventId: String,
      anonymousId: String,
      customerId: String,
      sessionId: String,
      source: String,
      eventType: String,
      productId: String,
      amount: Option[Double],
      currency: String,
      eventSec: Long,
      batchedAt: Long
  )

  private def person(
      p: Long,
      customers: ArrayBuffer[CdpCustomer],
      snapshot: ArrayBuffer[CdpEvent],
      stream: ArrayBuffer[CdpEvent],
      identities: ArrayBuffer[CdpIdentity],
      stats: CdpGenStats
  ): Unit =
    val r        = CdpRandom.forKey(params.seed, 1, p)
    val idBefore = identities.size
    val pkey     = key(p)
    val personId = s"P${p}"
    val market   = Markets(r.pick(MarketWeights))
    val zone     = market.zones(r.nextInt(market.zones.size))
    val known    = r.bernoulli(KnownShare)
    val weight   = r.lognormal(-ActivitySigma * ActivitySigma / 2, ActivitySigma)

    // Sign-up: most customers are older than the history, some joined during it
    val signup =
      if r.bernoulli(RecentSignupShare) then
        origin - 1 - r.nextLong(HistoryDays * 86400L)
      else
        origin - HistoryDays * 86400L - r.nextLong(3 * 365 * 86400L)
    val nDevices = 1 + r.pick(ExtraDeviceWeights)
    val devices  = (0 until nDevices).map { d =>
      val source = Sources(r.pick(SourceWeights))
      val login  =
        if !known then
          Long.MaxValue
        else if d == 0 then
          signup
        else
          signup + r.exp(DeviceLoginMeanDays * 86400.0).toLong
      Device(s"a-${key(p * 4 + d)}", source, login)
    }
    val deviceWeights = DeviceWeights.take(nDevices)

    val customerId =
      if known then
        s"c${key(p ^ 0x7fffL << 40)}"
      else
        null
    val email =
      if known && r.bernoulli(EmailShare) then
        s"u${pkey}@${EmailDomains(r.nextInt(EmailDomains.size))}"
      else
        null
    val phone =
      if known && r.bernoulli(PhoneShare) then
        phoneOf(p)
      else
        null
    val emailOptIn    = email != null && r.bernoulli(EmailOptInRate)
    val hasMobile     = devices.exists(_.mobile)
    val pushOptIn     = known && hasMobile && r.bernoulli(PushOptInRate)
    val signupChannel =
      if r.bernoulli(StoreSignupShare) then
        "store"
      else
        devices.head.source

    // Behavioural sessions over the history and the horizon, in time order
    val nHist   = r.poisson(weight * histSessions)
    val nStream = r.poisson(weight * streamSessions)
    val starts  = (
      Seq.fill(nHist)(diurnal(r, histStart, historyEnd, zone.offsetSec)) ++
        Seq.fill(nStream)(diurnal(r, origin, horizonEnd, zone.offsetSec))
    ).sorted
    val loggedIn         = Array.tabulate(nDevices)(d => devices(d).loginSec < histStart)
    val raws             = ArrayBuffer.empty[Raw]
    var seq              = 0
    def nextId(): String =
      seq += 1
      s"e${pkey}-${seq}"

    starts
      .zipWithIndex
      .foreach { (start, k) =>
        val d       = r.pick(deviceWeights)
        val dev     = devices(d)
        val session = s"s${pkey}-${k}"
        val batched =
          if dev.mobile && r.bernoulli(MobileBatchShare) then
            1L
          else
            -1L
        val events = ArrayBuffer.empty[Raw]
        var t      = start
        def add(eventType: String, product: String, amount: Option[Double], cust: String): Unit =
          events +=
            Raw(
              nextId(),
              dev.anonymousId,
              cust,
              session,
              dev.source,
              eventType,
              product,
              amount,
              amount.map(_ => market.currency).orNull,
              t,
              -1
            )
          t += 5 + r.exp(MeanGapSec).toLong
        if !loggedIn(d) && start >= dev.loginSec then
          loggedIn(d) = true
          add("login", null, None, customerId)
        val cust =
          if loggedIn(d) then
            customerId
          else
            null
        add("page_view", null, None, cust)
        val views    = 1 + r.geometric(MeanExtraViews)
        val products = (0 until views).map(_ => s"sku-${r.zipf(ProductCdf)}")
        products.foreach(add("product_view", _, None, cust))
        var stage = 0
        if r.bernoulli(PCart) then
          add("add_to_cart", products(r.nextInt(products.size)), None, cust)
          stage = 1
          if r.bernoulli(PCheckoutGivenCart) then
            add("checkout", null, None, cust)
            stage = 2
            if r.bernoulli(PPurchaseGivenCheckout) then
              add("purchase", products.head, Some(orderValue(r, market)), cust)
              stage = 3
        val batchedAt =
          if batched > 0 then
            t + 3600L + r.nextLong(11 * 3600L)
          else
            -1L
        raws ++= events.map(_.copy(batchedAt = batchedAt))
        stats.addSession(stage, events.last.eventSec - start, start >= origin)
      }

    // Messages: weekly email and push campaigns to people who opted in. The CRM snapshot shows
    // consent as of the origin, after the history's unsubscribes
    var emailConsent = emailOptIn
    if email != null then
      var optedIn = emailOptIn
      var c       = campaignStart(EmailCampaignDow, EmailCampaignHour)
      while c < horizonEnd do
        if optedIn && c >= signup && r.bernoulli(CampaignReach) then
          val msg                                 = s"m${pkey}-${c / 86400}"
          val sent                                = c + r.nextLong(1800)
          def m(eventType: String, at: Long): Raw = Raw(
            nextId(),
            null,
            customerId,
            msg,
            "email",
            eventType,
            null,
            None,
            null,
            at,
            -1
          )
          raws += m("email_send", sent)
          val opened  = r.bernoulli(EmailOpenRate)
          var clicked = false
          if opened then
            val openAt = sent + 60 + r.exp(3 * 3600.0).toLong
            raws += m("email_open", openAt)
            clicked = r.bernoulli(EmailClickRate / EmailOpenRate)
            if clicked then
              raws += m("email_click", openAt + 10 + r.exp(300.0).toLong)
          val unsub = r.bernoulli(EmailUnsubscribeRate)
          if unsub then
            val unsubAt = sent + 120 + r.exp(86400.0).toLong
            raws += m("email_unsubscribe", unsubAt)
            optedIn = false
            if unsubAt < origin then
              emailConsent = false
          stats.addEmail(opened, clicked, unsub)
        end if
        c += 7 * 86400L
      end while
      stats.addEmailConsent(emailConsent)
    end if
    if pushOptIn then
      val dev = devices.find(_.mobile).get
      var c   = campaignStart(PushCampaignDow, PushCampaignHour)
      while c < horizonEnd do
        // Only a device that has logged in receives pushes for the customer
        if c >= dev.loginSec && r.bernoulli(CampaignReach) then
          val msg                                 = s"n${pkey}-${c / 86400}"
          val sent                                = c + r.nextLong(600)
          def m(eventType: String, at: Long): Raw = Raw(
            nextId(),
            dev.anonymousId,
            customerId,
            msg,
            "push",
            eventType,
            null,
            None,
            null,
            at,
            -1
          )
          raws += m("push_send", sent)
          val opened = r.bernoulli(PushOpenRate)
          if opened then
            raws += m("push_open", sent + 5 + r.exp(1200.0).toLong)
          stats.addPush(opened)
        c += 7 * 86400L
    if known then
      stats.addPushConsent(hasMobile, pushOptIn)

    // Arrivals: deliveries of each event; the first delivery decides snapshot or stream
    var lastHistSession = Long.MinValue
    var behavioural     = 0
    var streamEvents    = 0
    var identified      = false
    raws.foreach { e =>
      if e.customerId != null then
        identified = true
      val isSession = e.source != "email" && e.source != "push"
      if isSession then
        behavioural += 1
        if e.eventSec < origin then
          lastHistSession = math.max(lastHistSession, e.eventSec)
      val ds            = deliveries(r, e)
      def row(at: Long) = CdpEvent(
        e.eventId,
        e.anonymousId,
        e.customerId,
        e.sessionId,
        e.source,
        e.eventType,
        e.productId,
        e.amount,
        e.currency,
        e.eventSec,
        at
      )
      if ds.head <= origin then
        snapshot += row(ds.head)
        stats.snapshotEvents += 1
      else
        streamEvents += 1
        stats.addAccepted(e.eventSec, ds.head, e.batchedAt >= 0)
      ds.foreach { at =>
        if at > origin then
          stream += row(at)
          stats.addDelivery(at)
      }
    }
    stats.addPerson(behavioural, streamEvents > 0, raws.nonEmpty, identified, known)

    if known then
      val stage =
        if origin - signup < 30 * 86400L then
          "new"
        else if lastHistSession != Long.MinValue && origin - lastHistSession < 30 * 86400L then
          "active"
        else if lastHistSession != Long.MinValue then
          "lapsing"
        else
          "dormant"
      customers +=
        CdpCustomer(
          customerId,
          email,
          phone,
          market.country,
          zone.name,
          signupChannel,
          stage,
          emailConsent,
          pushOptIn,
          signup
        )
      identities += CdpIdentity("customer_id", customerId, personId)
      if email != null then
        identities += CdpIdentity("email", email, personId)
      if phone != null then
        identities += CdpIdentity("phone", phone, personId)
    val used = raws.iterator.map(_.anonymousId).filter(_ != null).toSet
    devices
      .filter(d => used.contains(d.anonymousId))
      .foreach(d => identities += CdpIdentity("anonymous_id", d.anonymousId, personId))
    stats.identityKeys += identities.size - idBefore

  end person

  // Deliveries of one event, in time order: the first, then retries
  private def deliveries(r: CdpRandom, e: Raw): Seq[Long] =
    val first =
      if e.batchedAt >= 0 then
        e.batchedAt + r.nextLong(5)
      else
        val u = r.nextDouble()
        val d =
          if u < WithinMinuteShare then
            1 + math.min(58L, r.exp(MeanFastDelaySec).toLong)
          else if u < WithinMinuteShare + WithinHalfHourShare then
            60 + r.nextLong(1740)
          else
            1800 + r.nextLong(3 * 3600L)
        e.eventSec + d
    val firstAt = release(first, r)
    if r.bernoulli(RetryRate) then
      val retry = release(firstAt + 10 + r.exp(120.0).toLong, r)
      if r.bernoulli(SecondRetryRate) then
        Seq(firstAt, retry, release(retry + 30 + r.exp(600.0).toLong, r))
      else
        Seq(firstAt, retry)
    else
      Seq(firstAt)

  // A time in [from, until) drawn with the daily and weekly cycle of the person's local time
  private def diurnal(r: CdpRandom, from: Long, until: Long, offsetSec: Int): Long =
    var t     = from + r.nextLong(until - from)
    var tries = 0
    while tries < 32 && !r.bernoulli(cycleWeight(t + offsetSec) / MaxCycleWeight) do
      t = from + r.nextLong(until - from)
      tries += 1
    t

  private def cycleWeight(local: Long): Double =
    val hour = Math.floorMod(local / 3600, 24L).toInt
    // 1970-01-01 is a Thursday: day 2 is Saturday, 3 Sunday
    val dow     = Math.floorMod(local / 86400 + 3, 7L).toInt // 0 = Monday
    val weekend =
      if dow >= 5 then
        WeekendFactor
      else
        1.0
    HourWeights(hour) * weekend

  // The first campaign at the given weekday (0 = Monday) and UTC hour at or after the history start
  private def campaignStart(dow: Int, hour: Int): Long =
    // The origin is a Monday 00:00 UTC
    var c = origin + dow * 86400L + hour * 3600L
    while c - 7 * 86400L >= histStart do
      c -= 7 * 86400L
    c

  private def orderValue(r: CdpRandom, m: Market): Double =
    val usd = r.lognormal(StrictMath.log(MeanOrderUsd) - OrderSigma * OrderSigma / 2, OrderSigma)
    val v   = usd * m.perUsd
    if m.currency == "JPY" then
      StrictMath.rint(v)
    else
      StrictMath.rint(v * 100) / 100

end CdpGen

/** A market: country, its time zones with UTC offsets, and its currency */
case class Market(country: String, zones: IndexedSeq[Zone], currency: String, perUsd: Double)
case class Zone(name: String, offsetSec: Int)

object CdpGen:
  /** Bumped whenever a generated value changes, so a fixture ID always names the same rows */
  val Version: Int = 1

  val PeoplePerScaleFactor: Long = 1_000_000L
  val BlockPeople: Long          = 10_000L
  val DefaultHorizonDays: Int    = 7
  val HistoryDays: Int           = 90

  /** The start of the horizon, a Monday; the snapshot holds what arrived before it */
  val Origin: LocalDateTime = LocalDateTime.parse("2026-03-02T00:00:00")

  /** Behavioural events per person in the history; messages add about 3 more */
  val HistorySessionEventsPerPerson: Double = 7.0

  // People and identity keys (assumptions)
  val KnownShare: Double                     = 0.7
  val RecentSignupShare: Double              = 0.1
  val EmailShare: Double                     = 0.9
  val PhoneShare: Double                     = 0.5
  val StoreSignupShare: Double               = 0.1
  val DeviceLoginMeanDays: Double            = 45.0
  val ExtraDeviceWeights: IndexedSeq[Double] = IndexedSeq(0.55, 0.30, 0.15)
  val DeviceWeights: IndexedSeq[Double]      = IndexedSeq(0.6, 0.3, 0.1)
  val Sources: IndexedSeq[String]            = IndexedSeq("web", "ios", "android")
  val SourceWeights: IndexedSeq[Double]      = IndexedSeq(0.5, 0.25, 0.25)
  val EmailDomains: IndexedSeq[String] = IndexedSeq("example.com", "example.net", "example.org")

  // Heavy-tailed activity: a lognormal weight with mean 1
  val ActivitySigma: Double = 1.2

  // Sessions and the funnel (CdpGenTargets cites the sources)
  val MeanExtraViews: Double         = 2.0
  val PCart: Double                  = 0.07
  val PPurchaseGivenCheckout: Double = 0.46
  val PCheckoutGivenCart: Double     = 0.30 / PPurchaseGivenCheckout
  val MeanGapSec: Double             = 40.0
  val MeanOrderUsd: Double           = 80.0
  val OrderSigma: Double             = 0.8

  /** Events per session: a landing page view, product views, and the funnel steps */
  val MeanEventsPerSession: Double =
    1 + 1 + MeanExtraViews + PCart * (1 + PCheckoutGivenCart * (1 + PPurchaseGivenCheckout))

  // Messages
  val EmailOptInRate: Double       = 0.6
  val PushOptInRate: Double        = 0.5
  val CampaignReach: Double        = 0.3
  val EmailOpenRate: Double        = 0.3563
  val EmailClickRate: Double       = 0.0262
  val EmailUnsubscribeRate: Double = 0.0022
  val PushOpenRate: Double         = 0.032
  val EmailCampaignDow: Int        = 1  // Tuesday
  val EmailCampaignHour: Int       = 15 // UTC
  val PushCampaignDow: Int         = 3  // Thursday
  val PushCampaignHour: Int        = 18

  // Arrivals (assumptions)
  val WithinMinuteShare: Double   = 0.90
  val WithinHalfHourShare: Double = 0.09
  val MeanFastDelaySec: Double    = 4.0
  val MobileBatchShare: Double    = 0.12
  val RetryRate: Double           = 0.012
  val SecondRetryRate: Double     = 0.25
  val OutagesPerWeek: Double      = 3.0

  // Local-hour weights of session starts, and the weekend uplift (assumptions)
  val HourWeights: IndexedSeq[Double] = IndexedSeq(
    0.3, 0.2, 0.15, 0.1, 0.1, 0.15, 0.3, 0.5, 0.7, 0.8, 0.9, 1.0, 1.0, 0.95, 0.9, 0.9, 0.95, 1.0,
    1.1, 1.2, 1.2, 1.0, 0.8, 0.5
  )

  val WeekendFactor: Double  = 1.15
  val MaxCycleWeight: Double = HourWeights.max * WeekendFactor

  val Markets: IndexedSeq[Market] = IndexedSeq(
    Market(
      "US",
      IndexedSeq(
        Zone("America/New_York", -5 * 3600),
        Zone("America/Chicago", -6 * 3600),
        Zone("America/Los_Angeles", -8 * 3600)
      ),
      "USD",
      1.0
    ),
    Market("JP", IndexedSeq(Zone("Asia/Tokyo", 9 * 3600)), "JPY", 150.0),
    Market("GB", IndexedSeq(Zone("Europe/London", 0)), "GBP", 0.79),
    Market("DE", IndexedSeq(Zone("Europe/Berlin", 3600)), "EUR", 0.92),
    Market("FR", IndexedSeq(Zone("Europe/Paris", 3600)), "EUR", 0.92),
    Market("AU", IndexedSeq(Zone("Australia/Sydney", 10 * 3600)), "AUD", 1.5),
    Market("BR", IndexedSeq(Zone("America/Sao_Paulo", -3 * 3600)), "BRL", 5.0),
    Market("IN", IndexedSeq(Zone("Asia/Kolkata", 19800)), "INR", 83.0)
  )

  val MarketWeights: IndexedSeq[Double] = IndexedSeq(0.40, 0.15, 0.10, 0.10, 0.07, 0.05, 0.07, 0.06)

  /** The product catalog: popularity follows Zipf's law with exponent 1 */
  val Products: Int             = 20_000
  val ProductCdf: Array[Double] =
    val w   = Array.tabulate(Products)(i => 1.0 / (i + 1))
    val sum = w.sum
    var acc = 0.0
    w.map { x =>
      acc += x / sum
      acc
    }

end CdpGen

/**
  * SplitMix64: a small random stream whose values are fixed by its seed on every platform. Doubles
  * derive from `StrictMath`, which gives the same bits on every JVM
  */
final class CdpRandom(private var state: Long):
  def nextLong(): Long =
    state += 0x9e3779b97f4a7c15L
    CdpRandom.mix(state)

  /** Uniform in [0, n) */
  def nextLong(n: Long): Long = Math.floorMod(nextLong() >>> 1, n)
  def nextInt(n: Int): Int    = nextLong(n.toLong).toInt

  /** Uniform in [0, 1) */
  def nextDouble(): Double = (nextLong() >>> 11).toDouble / (1L << 53).toDouble

  def bernoulli(p: Double): Boolean = nextDouble() < p

  def exp(mean: Double): Double = -mean * StrictMath.log(1 - nextDouble())

  def normal(): Double =
    val u = 1 - nextDouble()
    val v = nextDouble()
    StrictMath.sqrt(-2 * StrictMath.log(u)) * StrictMath.cos(2 * math.Pi * v)

  def lognormal(mu: Double, sigma: Double): Double = StrictMath.exp(mu + sigma * normal())

  /** Failures before the first success, with the given mean */
  def geometric(mean: Double): Int =
    val q = mean / (1 + mean)
    var n = 0
    while n < 50 && nextDouble() < q do
      n += 1
    n

  def poisson(mean: Double): Int =
    if mean <= 0 then
      0
    else if mean < 30 then
      val l = StrictMath.exp(-mean)
      var k = 0
      var p = nextDouble()
      while p > l do
        k += 1
        p *= nextDouble()
      k
    else
      math.max(0, StrictMath.rint(mean + StrictMath.sqrt(mean) * normal()).toInt)

  /** An index drawn by `weights`, which sum to about 1 */
  def pick(weights: IndexedSeq[Double]): Int =
    val total = weights.sum
    val u     = nextDouble() * total
    var acc   = 0.0
    var i     = 0
    while i < weights.size - 1 && {
        acc += weights(i);
        acc <= u
      }
    do
      i += 1
    i

  /** A 1-based rank drawn from a cumulative distribution */
  def zipf(cdf: Array[Double]): Int =
    val i = java.util.Arrays.binarySearch(cdf, nextDouble())
    (
      if i >= 0 then
        i
      else
        -i - 1
    ).min(cdf.length - 1) + 1

end CdpRandom

object CdpRandom:
  /** The SplitMix64 finalizer: a bijection of 64-bit values */
  def mix(z0: Long): Long =
    var z = z0
    z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L
    z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL
    z ^ (z >>> 31)

  /** The stream of one key in one family (people, outages, ...) of a seed */
  def forKey(seed: Long, family: Long, key: Long): CdpRandom = CdpRandom(
    mix(mix(seed * 0x9e3779b97f4a7c15L + family) + key)
  )

end CdpRandom
