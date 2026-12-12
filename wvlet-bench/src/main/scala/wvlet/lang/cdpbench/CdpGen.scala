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
    receivedSec: Long,
    // The campaign of an email or push event; null for other events
    campaignId: String = null
)

/** Hidden ground truth: the person behind an identity key, as a row of `truth/identities` */
case class CdpIdentity(keyType: String, keyValue: String, personId: String)

/**
  * A change of a customer's attributes, as a row of `attribute_updates`. A None or null field
  * leaves that attribute unchanged
  */
case class CdpAttributeUpdate(
    customerId: String,
    lifecycleStage: String,
    emailOptIn: Option[Boolean],
    pushOptIn: Option[Boolean],
    updatedSec: Long,
    receivedSec: Long
)

/** A request to erase a customer's records, as a row of `deletion_requests` */
case class CdpDeletionRequest(customerId: String, receivedSec: Long)

/** The rows of a range of people, in person order */
case class CdpRows(
    customers: IndexedSeq[CdpCustomer],
    updates: IndexedSeq[CdpAttributeUpdate],
    deletions: IndexedSeq[CdpDeletionRequest],
    snapshot: IndexedSeq[CdpEvent],
    stream: IndexedSeq[CdpEvent],
    identities: IndexedSeq[CdpIdentity],
    orderLines: IndexedSeq[CdpOrderLine],
    orderUpdates: IndexedSeq[CdpOrderUpdate],
    stats: CdpGenStats
)

/**
  * Parameters of a generated cdp-bench dataset. The fixture ID names them; until a first release,
  * generator changes are caught by the pinned checksum of `CdpGenTest`, not by a version
  *
  * @param scaleFactor
  *   1.0 is 1M people and about 10M historical events
  * @param streamEventsPerDay
  *   behavioural events arriving per day during the horizon; by default the history's daily rate.
  *   Messages follow their campaign schedule on top
  * @param outOfOrderGroup
  *   events of a session (or message) are delivered in groups of this size, in random order within
  *   each group; 1 keeps the order the delays give
  * @param delayedShare
  *   the share of events whose first delivery is held back a further `delaySec`
  * @param tailShare
  *   the share of events that arrive one to three days late, later than any policy window
  * @param deletionRate
  *   deletion requests per known customer and week of the horizon
  */
case class CdpGenParams(
    scaleFactor: Double,
    seed: Long = 1L,
    streamEventsPerDay: Option[Long] = None,
    horizonDays: Int = CdpGen.DefaultHorizonDays,
    outOfOrderGroup: Int = 1,
    delayedShare: Double = CdpGen.DelayedShare,
    delaySec: Long = CdpGen.DelaySec,
    tailShare: Double = CdpGen.TailShare,
    deletionRate: Double = CdpGen.DeletionRate
):
  require(scaleFactor > 0, s"scale factor must be positive: ${scaleFactor}")
  require(horizonDays > 0, s"horizon must be at least one day: ${horizonDays}")
  require(outOfOrderGroup >= 1, s"out-of-order group must be at least 1: ${outOfOrderGroup}")
  require(delayedShare >= 0 && delayedShare <= 1, s"delayed share out of [0, 1]: ${delayedShare}")
  require(delaySec >= 0, s"delay must not be negative: ${delaySec}")
  require(tailShare >= 0 && tailShare <= 1, s"tail share out of [0, 1]: ${tailShare}")
  require(deletionRate >= 0, s"deletion rate must not be negative: ${deletionRate}")

  def people: Long = math.max(1L, math.round(scaleFactor * CdpGen.PeoplePerScaleFactor))

  def eventsPerDay: Long = streamEventsPerDay.getOrElse(
    math.round(people * CdpGen.HistorySessionEventsPerPerson / CdpGen.HistoryDays)
  )

  def scaleText: String = java.math.BigDecimal.valueOf(scaleFactor).stripTrailingZeros.toPlainString

  /**
    * `cdp-bench-sf<n>-s<seed>`, with `-r<events per day>`, `-h<days>`, `-g<out-of-order group>`,
    * `-d<delayed share>x<delay sec>`, `-t<tail share>`, and `-x<deletion rate>` when they aren't
    * the defaults
    */
  def fixtureId: String =
    def num(d: Double): String = java.math.BigDecimal.valueOf(d).stripTrailingZeros.toPlainString
    val rate                   = streamEventsPerDay.map(r => s"-r${r}").getOrElse("")
    val h                      =
      if horizonDays == CdpGen.DefaultHorizonDays then
        ""
      else
        s"-h${horizonDays}"
    val g =
      if outOfOrderGroup == 1 then
        ""
      else
        s"-g${outOfOrderGroup}"
    val d =
      if delayedShare == CdpGen.DelayedShare && delaySec == CdpGen.DelaySec then
        ""
      else
        s"-d${num(delayedShare)}x${delaySec}"
    val t =
      if tailShare == CdpGen.TailShare then
        ""
      else
        s"-t${num(tailShare)}"
    val x =
      if deletionRate == CdpGen.DeletionRate then
        ""
      else
        s"-x${num(deletionRate)}"
    s"cdp-bench-sf${scaleText}-s${seed}${rate}${h}${g}${d}${t}${x}"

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
  def withOutOfOrderGroup(n: Int): CdpGenParams     = copy(outOfOrderGroup = n)
  def withDelayedShare(p: Double): CdpGenParams     = copy(delayedShare = p)
  def withDelaySec(sec: Long): CdpGenParams         = copy(delaySec = sec)
  def withTailShare(p: Double): CdpGenParams        = copy(tailShare = p)
  def withDeletionRate(r: Double): CdpGenParams     = copy(deletionRate = r)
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

  /** The catalog, campaigns, and order rows */
  val reference: CdpGenReference = CdpGenReference(params, campaignStart)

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
    val out   = Out()
    val stats = CdpGenStats(params)
    var p     = from
    while p < until do
      person(p, out, stats)
      p += 1
    CdpRows(
      out.customers.toIndexedSeq,
      out.updates.toIndexedSeq,
      out.deletions.toIndexedSeq,
      out.snapshot.toIndexedSeq,
      out.stream.toIndexedSeq,
      out.identities.toIndexedSeq,
      out.orderLines.toIndexedSeq,
      out.orderUpdates.toIndexedSeq,
      stats
    )

  /** The rows of block `b` */
  def block(b: Int): CdpRows =
    val (from, until) = params.blockRange(b)
    generate(from, until)

  private class Out:
    val customers    = ArrayBuffer.empty[CdpCustomer]
    val updates      = ArrayBuffer.empty[CdpAttributeUpdate]
    val deletions    = ArrayBuffer.empty[CdpDeletionRequest]
    val snapshot     = ArrayBuffer.empty[CdpEvent]
    val stream       = ArrayBuffer.empty[CdpEvent]
    val identities   = ArrayBuffer.empty[CdpIdentity]
    val orderLines   = ArrayBuffer.empty[CdpOrderLine]
    val orderUpdates = ArrayBuffer.empty[CdpOrderUpdate]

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
      batchedAt: Long,
      // The device clock's offset: the recorded event time is eventSec + skewSec, capped at the
      // first delivery
      skewSec: Long = 0,
      campaignId: String = null
  )

  /** A person before any activity: the first draws of the person's stream */
  private case class Profile(
      market: Market,
      zone: Zone,
      known: Boolean,
      weight: Double,
      signup: Long,
      devices: IndexedSeq[Device],
      customerId: String,
      email: String,
      phone: String
  )

  private def profile(p: Long, r: CdpRandom): Profile =
    val market = Markets(r.pick(MarketWeights))
    val zone   = market.zones(r.nextInt(market.zones.size))
    val known  = r.bernoulli(KnownShare)
    val weight = r.lognormal(-ActivitySigma * ActivitySigma / 2, ActivitySigma)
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
    val customerId =
      if known then
        s"c${key(p ^ 0x7fffL << 40)}"
      else
        null
    val email =
      if known && r.bernoulli(EmailShare) then
        s"u${key(p)}@${EmailDomains(r.nextInt(EmailDomains.size))}"
      else
        null
    val phone =
      if known && r.bernoulli(PhoneShare) then
        phoneOf(p)
      else
        null
    Profile(market, zone, known, weight, signup, devices, customerId, email, phone)

  end profile

  /** The profile of another person, as that person's own generation draws it */
  private def profileOf(q: Long): Profile = profile(q, CdpRandom.forKey(params.seed, 1, q))

  /** Junk values a customer typed into the CRM in place of a real email and phone, or nulls */
  private def junk(p: Long): (String, String) =
    val r = CdpRandom.forKey(params.seed, 7, p)
    val e =
      if r.bernoulli(JunkEmailRate) then
        JunkEmails(r.nextInt(JunkEmails.size))
      else
        null
    val ph =
      if r.bernoulli(JunkPhoneRate) then
        JunkPhones(r.nextInt(JunkPhones.size))
      else
        null
    (e, ph)

  /** The email the CRM record of a person shows, unless the person shares a household's email */
  private def ownCrmEmail(p: Long, prof: Profile): String =
    if prof.email == null then
      null
    else
      Option(junk(p)._1).getOrElse(prof.email)

  /**
    * People 2h and 2h + 1 form household h. Its own stream decides whether the second logs in on
    * the first's main device and whether its CRM record shows the first's email
    */
  private case class Household(sharesDevice: Boolean, sharesEmail: Boolean)

  private def household(h: Long): Household =
    val r = CdpRandom.forKey(params.seed, 4, h)
    Household(r.bernoulli(SharedDeviceRate), r.bernoulli(SharedEmailRate))

  /**
    * The person whose phone number was recycled to `p`, or -1. The number's own stream (seeded by
    * its first owner) decides whether it is recycled
    */
  private def recycledFrom(p: Long): Long =
    val q = Math.floorMod(p - RecycleStride, params.people)
    if q != p && CdpRandom.forKey(params.seed, 5, q).bernoulli(RecycledPhoneRate) then
      q
    else
      -1L

  /** Whether person `p` is a bot: its own stream decides, so others can ask */
  private def isBot(p: Long): Boolean = CdpRandom.forKey(params.seed, 8, p).bernoulli(BotShare)

  /** The clock offset of device `d` of person `p`: some mobile devices run fast or slow */
  private def deviceSkew(p: Long, d: Int, dev: Device): Long =
    if !dev.mobile then
      0L
    else
      val r = CdpRandom.forKey(params.seed, 9, p * 4 + d)
      if r.bernoulli(SkewedDeviceShare) then
        StrictMath.rint(r.normal() * SkewSigmaSec).toLong
      else
        0L

  private def person(p: Long, out: Out, stats: CdpGenStats): Unit =
    if isBot(p) then
      bot(p, out, stats)
      return
    val r = CdpRandom.forKey(params.seed, 1, p)
    // Identity conflicts and attribute updates draw from a second stream. Their outcomes still
    // change the activity stream's draws (logins add events), so a rate change moves the checksum
    val x        = CdpRandom.forKey(params.seed, 6, p)
    val idBefore = out.identities.size
    val pkey     = key(p)
    val personId = s"P${p}"
    val prof     = profile(p, r)
    import prof.*
    val nDevices      = devices.size
    val deviceWeights = DeviceWeights.take(nDevices)
    val emailOptIn    = email != null && r.bernoulli(EmailOptInRate)
    val hasMobile     = devices.exists(_.mobile)
    // People whose main device is an app opt in to push more often than web-first people
    val pushOptIn =
      known && hasMobile &&
        r.bernoulli(
          if devices.head.mobile then
            PushOptInAppPrimary
          else
            PushOptInWebPrimary
        )
    val signupChannel =
      if r.bernoulli(StoreSignupShare) then
        "store"
      else
        devices.head.source

    // Conflicts: a household's second person may log in on the first's main device and share its
    // email; a phone number may come from another person; junk values replace real ones
    val hh =
      if known && p % 2 == 1 && !isBot(p - 1) then
        household(p / 2)
      else
        Household(false, false)
    lazy val owner   = profileOf(p - 1)
    val sharedDevice =
      if hh.sharesDevice then
        owner.devices.head
      else
        null
    val ownerEmail =
      if hh.sharesEmail && owner.known then
        ownCrmEmail(p - 1, owner)
      else
        null
    val crmEmail =
      if ownerEmail != null then
        ownerEmail
      else
        ownCrmEmail(p, prof)
    val recycled =
      if known then
        val q = recycledFrom(p)
        if q >= 0 && !isBot(q) then
          profileOf(q).phone
        else
          null
      else
        null
    val junkPhone = junk(p)._2
    val crmPhone  =
      if recycled != null then
        recycled
      else if phone != null && junkPhone != null then
        junkPhone
      else
        phone

    // A duplicate CRM account, created later, that one of the person's devices logs in to
    val dup        = known && x.bernoulli(DuplicateAccountRate)
    val dupId      = s"c${key(DupTag | p)}"
    val dupCreated =
      if dup then
        signup + x.nextLong(math.max(1L, origin - signup))
      else
        0L
    val dupDevice =
      if dup then
        x.nextInt(nDevices)
      else
        -1
    val dupLogin =
      if dup then
        dupCreated + x.exp(DuplicateLoginMeanDays * 86400.0).toLong
      else
        Long.MaxValue

    // Cleared cookies: a web device gets a new anonymous id at each churn time and is logged out
    val churns = devices.map { dev =>
      val b = ArrayBuffer.empty[Long]
      if !dev.mobile then
        var t = histStart + x.exp(CookieChurnMeanDays * 86400.0).toLong
        while t < horizonEnd do
          b += t
          t += x.exp(CookieChurnMeanDays * 86400.0).toLong
      b.toIndexedSeq
    }
    def churnId(d: Int, g: Int): String = s"a-${key(ChurnTag | (p << 12) | (d << 10) | g)}"

    // Behavioural sessions over the history and the horizon, in time order
    val nHist   = r.poisson(weight * histSessions)
    val nStream = r.poisson(weight * streamSessions)
    val starts  = (
      Seq.fill(nHist)(diurnal(r, histStart, historyEnd, zone.offsetSec)) ++
        Seq.fill(nStream)(diurnal(r, origin, horizonEnd, zone.offsetSec))
    ).sorted
    // The account each device is logged in to, or null, and its cookie generation
    val user =
      Array.tabulate(nDevices)(d =>
        if devices(d).loginSec < histStart then
          customerId
        else
          null
      )
    val gen             = Array.fill(nDevices)(0)
    val skews           = devices.indices.map(d => deviceSkew(p, d, devices(d)))
    lazy val sharedSkew = deviceSkew(p - 1, 0, sharedDevice)
    val churned         = ArrayBuffer.empty[String]
    val raws            = ArrayBuffer.empty[Raw]
    val orders          = ArrayBuffer.empty[CdpOrder]
    // Each send's campaign draws from its own stream, so it moves no other value
    val cr               = CdpRandom.forKey(params.seed, 12, p)
    var seq              = 0
    def nextId(): String =
      seq += 1
      s"e${pkey}-${seq}"

    starts
      .zipWithIndex
      .foreach { (start, k) =>
        val d      = r.pick(deviceWeights)
        val shared = sharedDevice != null && x.bernoulli(SharedDeviceUse)
        val dev    =
          if shared then
            sharedDevice
          else
            devices(d)
        if !shared then
          val g = churns(d).count(_ <= start)
          if g > gen(d) then
            gen(d) = g
            user(d) = null
            churned += churnId(d, g)
        val anonymousId =
          if shared || gen(d) == 0 then
            dev.anonymousId
          else
            churnId(d, gen(d))
        val skew =
          if shared then
            sharedSkew
          else
            skews(d)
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
              anonymousId,
              cust,
              session,
              dev.source,
              eventType,
              product,
              amount,
              amount.map(_ => market.currency).orNull,
              t,
              -1,
              skew
            )
          t += 5 + r.exp(MeanGapSec).toLong
        var cust: String = null
        if shared then
          // Another household member's device: log in for this session, or browse anonymously
          if !x.bernoulli(SharedAnonymousShare) then
            cust = customerId
            add("login", null, None, cust)
        else if known then
          val account =
            if d == dupDevice && start >= dupLogin then
              dupId
            else
              customerId
          if user(d) == null then
            // A cleared cookie logs in again only after the device's first login
            val login = start >= dev.loginSec && (gen(d) == 0 || x.bernoulli(ReloginRate))
            if login then
              user(d) = account
              add("login", null, None, account)
          else if user(d) != account then
            user(d) = account
            add("login", null, None, account)
          cust = user(d)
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
              orders += CdpOrder(events.last.eventId, events.last.eventSec, products)
              stage = 3
        if shared && cust != null && x.bernoulli(LogoutRate) then
          add("logout", null, None, cust)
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
    val unsubscribes = ArrayBuffer.empty[Long]
    if email != null then
      var optedIn = emailOptIn
      var c       = campaignStart(EmailCampaignDow, EmailCampaignHour)
      while c < horizonEnd do
        if optedIn && c >= signup && r.bernoulli(CampaignReach) then
          val msg      = s"m${pkey}-${c / 86400}"
          val sent     = c + r.nextLong(1800)
          val campaign = reference.campaignId(
            "email",
            c,
            cr.nextInt(CdpGenReference.EmailCampaignsPerWeek)
          )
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
            -1,
            campaignId = campaign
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
            unsubscribes += unsubAt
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
          val msg      = s"n${pkey}-${c / 86400}"
          val sent     = c + r.nextLong(600)
          val campaign = reference.campaignId(
            "push",
            c,
            cr.nextInt(CdpGenReference.PushCampaignsPerWeek)
          )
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
            -1,
            campaignId = campaign
          )
          raws += m("push_send", sent)
          val opened = r.bernoulli(PushOpenRate)
          if opened then
            raws += m("push_open", sent + 5 + r.exp(1200.0).toLong)
          stats.addPush(opened)
        c += 7 * 86400L
      end while
    end if
    if known then
      stats.addPushConsent(hasMobile, devices.head.mobile, pushOptIn)

    val arrived = arrive(r, raws.toIndexedSeq, out, stats)
    import arrived.*
    reference.orderRows(p, market, orders.toSeq, out.orderLines, out.orderUpdates, stats)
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
      out.customers +=
        CdpCustomer(
          customerId,
          crmEmail,
          crmPhone,
          market.country,
          zone.name,
          signupChannel,
          stage,
          emailConsent,
          pushOptIn,
          signup
        )
      if dup then
        val dupStage =
          if origin - dupCreated < 30 * 86400L then
            "new"
          else
            "dormant"
        out.customers +=
          CdpCustomer(
            dupId,
            s"u${key(DupEmailTag | p)}@${EmailDomains(x.nextInt(EmailDomains.size))}",
            null,
            market.country,
            zone.name,
            "web",
            dupStage,
            x.bernoulli(EmailOptInRate),
            false,
            dupCreated
          )
      out.identities += CdpIdentity("customer_id", customerId, personId)
      if email != null then
        out.identities += CdpIdentity("email", email, personId)
      if phone != null then
        out.identities += CdpIdentity("phone", phone, personId)
      if dup then
        out.identities += CdpIdentity("customer_id", dupId, personId)
        out.identities += CdpIdentity("email", out.customers.last.email, personId)
      stats.addConflicts(
        dup = dup,
        sharedDevice = hh.sharesDevice,
        sharedEmail = ownerEmail != null,
        recycledPhone = recycled != null,
        hasEmail = crmEmail != null && ownerEmail == null,
        junkEmail = crmEmail != null && ownerEmail == null && crmEmail != email,
        hasPhone = crmPhone != null && recycled == null,
        junkPhone = crmPhone != null && recycled == null && crmPhone != phone
      )
      updates(
        x,
        out,
        stats,
        customerId,
        stage,
        crmEmail != null,
        emailConsent,
        hasMobile,
        pushOptIn,
        signup,
        unsubscribes.toSeq
      )
      // A deletion request draws from its own stream, so its rate moves no other value
      val del = CdpRandom.forKey(params.seed, 10, p)
      if del.bernoulli(math.min(1.0, params.deletionRate * params.horizonDays / 7.0)) then
        out.deletions += CdpDeletionRequest(customerId, origin + del.nextLong(params.horizonSec))
    end if
    // Truth keys: every device of the person (a household member may use one it never does) and the
    // cookies it churned to. A junk value or a shared or recycled key keeps its first owner, or none
    devices.foreach(d => out.identities += CdpIdentity("anonymous_id", d.anonymousId, personId))
    // A churned cookie is recorded by the session that uses it first
    churned.foreach(a => out.identities += CdpIdentity("anonymous_id", a, personId))
    stats.addChurns(devices.count(!_.mobile), churns.map(_.size).sum)
    stats.identityKeys += out.identities.size - idBefore

  end person

  /**
    * Attribute updates of one customer: preference-center changes during the horizon (each toggles
    * a consent or moves the lifecycle stage), opt-outs that follow email unsubscribes, a preference
    * recorded at sign-up that arrives late and ties the CRM record's time, and two sources that
    * record different stages in the same second. Most arrive within two minutes, some hours late
    */
  private def updates(
      x: CdpRandom,
      out: Out,
      stats: CdpGenStats,
      customerId: String,
      crmStage: String,
      hasEmail: Boolean,
      emailConsent: Boolean,
      hasMobile: Boolean,
      pushOptIn: Boolean,
      signup: Long,
      unsubscribes: Seq[Long]
  ): Unit =
    val rows          = ArrayBuffer.empty[CdpAttributeUpdate]
    def delay(): Long =
      if x.bernoulli(LateUpdateShare) then
        3600L + x.nextLong(23 * 3600L)
      else
        1 + x.nextLong(120)
    def add(
        stage: String,
        emailOptIn: Option[Boolean],
        pushOptIn: Option[Boolean],
        at: Long,
        receivedAt: Long
    ): Unit = rows += CdpAttributeUpdate(customerId, stage, emailOptIn, pushOptIn, at, receivedAt)
    def otherStage(s: String): String = Stages(
      (Stages.indexOf(s) + 1 + x.nextInt(Stages.size - 1)) % Stages.size
    )

    var stage = crmStage
    var email = emailConsent
    var push  = pushOptIn
    val n     = x.poisson(AttributeUpdatesPerWeek * params.horizonDays / 7.0)
    Seq
      .fill(n)(origin + x.nextLong(params.horizonSec))
      .sorted
      .foreach { t =>
        x.pick(UpdateKindWeights) match
          case 0 if hasEmail =>
            email = !email
            add(null, Some(email), None, t, t + delay())
          case 1 if hasMobile =>
            push = !push
            add(null, None, Some(push), t, t + delay())
          case _ =>
            stage = otherStage(stage)
            add(stage, None, None, t, t + delay())
      }
    unsubscribes.filter(_ >= origin).foreach(t => add(null, Some(false), None, t, t + delay()))
    if hasEmail && x.bernoulli(CrmTieRate) then
      add(null, Some(!emailConsent), None, signup, origin + 1 + x.nextLong(params.horizonSec))
    if x.bernoulli(SameTimeTieRate) then
      val t = origin + x.nextLong(params.horizonSec)
      val a = otherStage(stage)
      add(a, None, None, t, t + delay())
      add(otherStage(a), None, None, t, t + delay())
    out.updates ++= rows
    stats.addUpdates(rows.toSeq)

  end updates

  private case class Arrived(
      behavioural: Int,
      streamEvents: Int,
      identified: Boolean,
      lastHistSession: Long
  )

  /**
    * Deliveries of a person's events: the first delivery decides snapshot or stream. With an
    * out-of-order group above 1, the deliveries of each group of a session's events are shuffled
    * among them, never before an event's own time
    */
  private def arrive(r: CdpRandom, raws: IndexedSeq[Raw], out: Out, stats: CdpGenStats): Arrived =
    val dels = raws.map(deliveries(r, _)).toArray
    val g    = params.outOfOrderGroup
    if g > 1 then
      var i = 0
      while i < raws.size do
        var j = i + 1
        while j < raws.size && j - i < g && raws(j).sessionId == raws(i).sessionId do
          j += 1
        var k = j - 1
        while k > i do
          val m = i + r.nextInt(k - i + 1)
          val t = dels(k)
          dels(k) = dels(m)
          dels(m) = t
          k -= 1
        (i until j).foreach { k =>
          val shift = raws(k).eventSec + 1 - dels(k).head
          if shift > 0 then
            dels(k) = dels(k).map(t => release(t + shift, r))
        }
        i = j
    var lastHistSession = Long.MinValue
    var behavioural     = 0
    var streamEvents    = 0
    var identified      = false
    // The latest first delivery of the earlier events of each session, to count overtaking ones
    val sessionLatest = scala.collection.mutable.HashMap.empty[String, Long]
    raws
      .indices
      .foreach { i =>
        val e  = raws(i)
        val ds = dels(i)
        require(ds.head > e.eventSec, s"${e.eventId} delivered before its time")
        if e.customerId != null then
          identified = true
        val isSession = e.source != "email" && e.source != "push"
        if isSession then
          behavioural += 1
          if e.eventSec < origin then
            lastHistSession = math.max(lastHistSession, e.eventSec)
        val recorded      = math.min(e.eventSec + e.skewSec, ds.head)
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
          recorded,
          at,
          e.campaignId
        )
        val overtakes = sessionLatest.get(e.sessionId).exists(ds.head < _)
        sessionLatest(e.sessionId) = math.max(
          sessionLatest.getOrElse(e.sessionId, ds.head),
          ds.head
        )
        if ds.head <= origin then
          out.snapshot += row(ds.head)
          stats.snapshotEvents += 1
        else
          streamEvents += 1
          stats.addAccepted(
            e.eventSec,
            recorded,
            ds.head,
            e.batchedAt >= 0,
            overtakes,
            e.skewSec != 0
          )
        ds.foreach { at =>
          if at > origin then
            out.stream += row(at)
            stats.addDelivery(at)
        }
      }
    Arrived(behavioural, streamEvents, identified, lastHistSession)

  end arrive

  /**
    * A bot: one anonymous web device that crawls product pages around the clock, a session a day of
    * regularly spaced views that never add to a cart
    */
  private def bot(p: Long, out: Out, stats: CdpGenStats): Unit =
    val r = CdpRandom.forKey(params.seed, 8, p)
    r.nextDouble() // the class draw of isBot
    val pkey   = key(p)
    val device = s"a-${key(p * 4)}"
    // Horizon sessions follow the stream rate, as people's do
    val rate   = params.eventsPerDay * HistoryDays / (params.people * HistorySessionEventsPerPerson)
    val starts = (
      Seq.fill(r.poisson(BotSessionsPerDay * HistoryDays))(
        histStart + r.nextLong(historyEnd - histStart)
      ) ++
        Seq.fill(r.poisson(BotSessionsPerDay * params.horizonDays * rate))(
          origin + r.nextLong(params.horizonSec)
        )
    ).sorted
    val raws = ArrayBuffer.empty[Raw]
    var seq  = 0
    starts
      .zipWithIndex
      .foreach { (start, k) =>
        val session = s"s${pkey}-${k}"
        (0 to BotViewsPerSession).foreach { v =>
          seq += 1
          val (eventType, product) =
            if v == 0 then
              ("page_view", null)
            else
              ("product_view", s"sku-${1 + r.nextInt(Products)}")
          raws +=
            Raw(
              s"e${pkey}-${seq}",
              device,
              null,
              session,
              "web",
              eventType,
              product,
              None,
              null,
              start + v * BotGapSec,
              -1
            )
        }
      }
    val arrived = arrive(r, raws.toIndexedSeq, out, stats)
    // Bots stay out of the activity histogram; addBot counts their events
    stats.addPerson(0, arrived.streamEvents > 0, raws.nonEmpty, false, false)
    stats.addBot(arrived.behavioural)
    out.identities += CdpIdentity("anonymous_id", device, s"P${p}")
    stats.identityKeys += 1

  end bot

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
    // Occasionally delayed events, and a tail later than any policy window
    val delayed =
      if r.bernoulli(params.delayedShare) then
        params.delaySec
      else
        0L
    val tail =
      if r.bernoulli(params.tailShare) then
        TailMinSec + r.nextLong(TailSpanSec)
      else
        0L
    val firstAt = release(first + delayed + tail, r)
    if r.bernoulli(RetryRate) then
      val retry = release(firstAt + 10 + r.exp(120.0).toLong, r)
      if r.bernoulli(SecondRetryRate) then
        Seq(firstAt, retry, release(retry + 30 + r.exp(600.0).toLong, r))
      else
        Seq(firstAt, retry)
    else
      Seq(firstAt)

  end deliveries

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
  val Stages: IndexedSeq[String]       = IndexedSeq("new", "active", "lapsing", "dormant")

  // Identity conflicts (assumptions; CdpGenTargets lists the shares they give)
  val SharedDeviceRate: Double     = 0.08 // households whose second person uses the first's device
  val SharedDeviceUse: Double      = 0.3  // that person's sessions on it
  val SharedAnonymousShare: Double = 0.3  // of those, sessions without a login
  val LogoutRate: Double           = 0.5  // logged-in sessions on it that end with a logout
  val SharedEmailRate: Double   = 0.05 // households whose second CRM record shows the first's email
  val RecycledPhoneRate: Double = 0.03 // phone numbers reassigned to another customer
  val RecycleStride: Long       = 7919
  val JunkEmailRate: Double     = 0.005
  val JunkPhoneRate: Double     = 0.01
  val JunkEmails: IndexedSeq[String] = IndexedSeq(
    "test@example.com",
    "none@example.com",
    "noreply@example.com"
  )

  val JunkPhones: IndexedSeq[String] = IndexedSeq("0000000000", "1234567890")
  val DuplicateAccountRate: Double   = 0.03
  val DuplicateLoginMeanDays: Double = 60.0
  val CookieChurnMeanDays: Double    = 30.0 // web cookies cleared, about monthly
  val ReloginRate: Double            = 0.3  // sessions on a cleared cookie that log in again

  // Attribute updates (assumptions)
  val AttributeUpdatesPerWeek: Double       = 0.05
  val DeletionRate: Double                  = 0.001
  val UpdateKindWeights: IndexedSeq[Double] = IndexedSeq(0.4, 0.3, 0.3) // email, push, stage
  val LateUpdateShare: Double               = 0.1
  val CrmTieRate: Double                    = 0.005
  val SameTimeTieRate: Double               = 0.005

  // Tags that keep generated keys of different kinds apart (`key` is a bijection)
  val DupTag: Long      = 1L << 61
  val DupEmailTag: Long = 3L << 60
  val ChurnTag: Long    = 1L << 62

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
  val PushOptInAppPrimary: Double  = 0.55 // people whose main device is an app
  val PushOptInWebPrimary: Double  = 0.30 // people whose main device is the web
  val CampaignReach: Double        = 0.3
  val EmailOpenRate: Double        = 0.3563
  val EmailClickRate: Double       = 0.0262
  val EmailUnsubscribeRate: Double = 0.0022
  val PushOpenRate: Double         = 0.032
  val EmailCampaignDow: Int        = 1    // Tuesday
  val EmailCampaignHour: Int       = 15   // UTC
  val PushCampaignDow: Int         = 3    // Thursday
  val PushCampaignHour: Int        = 18

  // Arrivals (assumptions)
  val WithinMinuteShare: Double   = 0.90
  val WithinHalfHourShare: Double = 0.09
  val MeanFastDelaySec: Double    = 4.0
  val MobileBatchShare: Double    = 0.12
  val RetryRate: Double           = 0.012
  val SecondRetryRate: Double     = 0.25
  val OutagesPerWeek: Double      = 3.0
  val DelayedShare: Double        = 0.005
  val DelaySec: Long              = 6 * 3600L
  val TailShare: Double           = 0.001
  val TailMinSec: Long            = 86400L
  val TailSpanSec: Long           = 2 * 86400L
  val SkewedDeviceShare: Double   = 0.05 // mobile devices whose clock is off
  val SkewSigmaSec: Double        = 900.0

  // Bots (assumptions): a small share of people crawl product pages
  val BotShare: Double          = 0.001
  val BotSessionsPerDay: Double = 1.0
  val BotViewsPerSession: Int   = 5
  val BotGapSec: Long           = 2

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
