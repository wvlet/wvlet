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

import scala.collection.mutable

/**
  * Aggregate statistics of generated rows. Every field adds up across ranges of people, so blocks
  * generated apart merge into the statistics of the whole dataset
  */
class CdpGenStats(params: CdpGenParams):
  import CdpGenStats.*

  private val origin     = params.originSec
  private val horizonEnd = origin + params.horizonSec

  var people: Long           = 0
  var knownPeople: Long      = 0
  var activePeople: Long     = 0
  var identifiedPeople: Long = 0
  var horizonActive: Long    = 0
  var identityKeys: Long     = 0
  var behavioural: Long      = 0
  // Behavioural events per person -> people
  val activity: mutable.Map[Int, Long] = mutable.Map.empty

  var sessions: Long         = 0
  var cartSessions: Long     = 0
  var checkoutSessions: Long = 0
  var purchaseSessions: Long = 0
  var sessionSecSum: Long    = 0
  var streamSessions: Long   = 0

  var knownWithEmail: Long  = 0
  var emailOptIns: Long     = 0
  var knownWithMobile: Long = 0
  var pushOptIns: Long      = 0
  var emailSends: Long      = 0
  var emailOpens: Long      = 0
  var emailClicks: Long     = 0
  var emailUnsubs: Long     = 0
  var pushSends: Long       = 0
  var pushOpens: Long       = 0

  var snapshotEvents: Long   = 0
  var streamAccepted: Long   = 0
  var streamDeliveries: Long = 0
  var withinMinute: Long     = 0
  var withinHalfHour: Long   = 0
  var overHour: Long         = 0
  var batchedAccepted: Long  = 0

  var duplicateAccounts: Long = 0
  var sharedDevices: Long     = 0
  var sharedEmails: Long      = 0
  var recycledPhones: Long    = 0
  var crmEmails: Long         = 0
  var junkEmails: Long        = 0
  var crmPhones: Long         = 0
  var junkPhones: Long        = 0
  var webDevices: Long        = 0
  var cookieChurns: Long      = 0
  var updates: Long           = 0
  var lateUpdates: Long       = 0
  var outOfOrderUpdates: Long = 0
  var bots: Long              = 0
  var botEvents: Long         = 0
  var overtaking: Long        = 0
  var skewedAccepted: Long    = 0
  var overDay: Long           = 0
  var appPrimaryMobile: Long  = 0
  var appPrimaryOptIns: Long  = 0
  var webPrimaryMobile: Long  = 0
  var webPrimaryOptIns: Long  = 0
  var orders: Long            = 0
  var cancelledOrders: Long   = 0
  var orderLines: Long        = 0
  var returnedLines: Long     = 0

  /** Sealed deliveries per tick of each interval in [[TickIntervals]], over the horizon */
  val ticks: Map[Long, Array[Long]] =
    TickIntervals.map(i => i -> Array.fill((params.horizonSec / i).toInt)(0L)).toMap

  /** Accepted stream events that are late at each interval */
  val late: mutable.Map[Long, Long] = mutable.Map.from(TickIntervals.map(_ -> 0L))
  var acceptedInHorizon: Long       = 0

  def addPerson(
      events: Int,
      activeInHorizon: Boolean,
      hasEvents: Boolean,
      identified: Boolean,
      known: Boolean
  ): Unit =
    people += 1
    behavioural += events
    activity(events) = activity.getOrElse(events, 0L) + 1
    if activeInHorizon then
      horizonActive += 1
    if hasEvents then
      activePeople += 1
      if identified then
        identifiedPeople += 1
    if known then
      knownPeople += 1

  /** A session that reached `stage` (0 view, 1 cart, 2 checkout, 3 purchase) */
  def addSession(stage: Int, lengthSec: Long, inHorizon: Boolean): Unit =
    sessions += 1
    sessionSecSum += lengthSec
    if inHorizon then
      streamSessions += 1
    if stage >= 1 then
      cartSessions += 1
    if stage >= 2 then
      checkoutSessions += 1
    if stage >= 3 then
      purchaseSessions += 1

  def addEmail(opened: Boolean, clicked: Boolean, unsubscribed: Boolean): Unit =
    emailSends += 1
    if opened then
      emailOpens += 1
    if clicked then
      emailClicks += 1
    if unsubscribed then
      emailUnsubs += 1

  def addEmailConsent(optIn: Boolean): Unit =
    knownWithEmail += 1
    if optIn then
      emailOptIns += 1

  def addPush(opened: Boolean): Unit =
    pushSends += 1
    if opened then
      pushOpens += 1

  def addPushConsent(hasMobile: Boolean, appPrimary: Boolean, optIn: Boolean): Unit =
    if hasMobile then
      knownWithMobile += 1
      if appPrimary then
        appPrimaryMobile += 1
      else
        webPrimaryMobile += 1
      if optIn then
        pushOptIns += 1
        if appPrimary then
          appPrimaryOptIns += 1
        else
          webPrimaryOptIns += 1

  def addBot(events: Int): Unit =
    bots += 1
    botEvents += events
    behavioural += events

  /** The identity conflicts of a known customer */
  def addConflicts(
      dup: Boolean,
      sharedDevice: Boolean,
      sharedEmail: Boolean,
      recycledPhone: Boolean,
      hasEmail: Boolean,
      junkEmail: Boolean,
      hasPhone: Boolean,
      junkPhone: Boolean
  ): Unit =
    def n(b: Boolean): Long =
      if b then
        1L
      else
        0L
    duplicateAccounts += n(dup)
    sharedDevices += n(sharedDevice)
    sharedEmails += n(sharedEmail)
    recycledPhones += n(recycledPhone)
    crmEmails += n(hasEmail)
    junkEmails += n(junkEmail)
    crmPhones += n(hasPhone)
    junkPhones += n(junkPhone)

  def addChurns(web: Int, churns: Int): Unit =
    webDevices += web
    cookieChurns += churns

  /**
    * The attribute updates of one customer: late ones arrive over an hour after their time, and
    * out-of-order ones arrive after an update with a later time
    */
  def addUpdates(rows: Seq[CdpAttributeUpdate]): Unit =
    updates += rows.size
    lateUpdates += rows.count(u => u.receivedSec - u.updatedSec > 3600)
    var latest = Long.MinValue
    rows
      .sortBy(_.receivedSec)
      .foreach { u =>
        if u.updatedSec < latest then
          outOfOrderUpdates += 1
        latest = math.max(latest, u.updatedSec)
      }

  /**
    * The first delivery of an event that arrives in the stream. Delays count from the event's true
    * time, lateness from its recorded time (a skewed device clock moves it). `overtakes` is an
    * event delivered before an earlier event of its session
    */
  def addAccepted(
      eventSec: Long,
      recordedSec: Long,
      firstAt: Long,
      batched: Boolean,
      overtakes: Boolean,
      skewed: Boolean
  ): Unit =
    streamAccepted += 1
    val delay = firstAt - eventSec
    if delay < 60 then
      withinMinute += 1
    if delay < 1800 then
      withinHalfHour += 1
    if delay > 3600 then
      overHour += 1
    if delay > 86400 then
      overDay += 1
    if batched then
      batchedAccepted += 1
    if overtakes then
      overtaking += 1
    if skewed then
      skewedAccepted += 1
    if firstAt <= horizonEnd then
      acceptedInHorizon += 1
      TickIntervals.foreach { i =>
        val prevCutoff = origin + (firstAt - origin - 1) / i * i
        if recordedSec <= prevCutoff then
          late(i) += 1
      }

  end addAccepted

  /** A delivery after the origin: a first delivery or a retry */
  def addDelivery(at: Long): Unit =
    streamDeliveries += 1
    if at <= horizonEnd then
      TickIntervals.foreach { i =>
        ticks(i)(((at - origin - 1) / i).toInt) += 1
      }

  def merge(o: CdpGenStats): Unit =
    people += o.people
    knownPeople += o.knownPeople
    activePeople += o.activePeople
    identifiedPeople += o.identifiedPeople
    horizonActive += o.horizonActive
    identityKeys += o.identityKeys
    behavioural += o.behavioural
    o.activity.foreach((k, v) => activity(k) = activity.getOrElse(k, 0L) + v)
    sessions += o.sessions
    cartSessions += o.cartSessions
    checkoutSessions += o.checkoutSessions
    purchaseSessions += o.purchaseSessions
    sessionSecSum += o.sessionSecSum
    streamSessions += o.streamSessions
    knownWithEmail += o.knownWithEmail
    emailOptIns += o.emailOptIns
    knownWithMobile += o.knownWithMobile
    pushOptIns += o.pushOptIns
    emailSends += o.emailSends
    emailOpens += o.emailOpens
    emailClicks += o.emailClicks
    emailUnsubs += o.emailUnsubs
    pushSends += o.pushSends
    pushOpens += o.pushOpens
    snapshotEvents += o.snapshotEvents
    streamAccepted += o.streamAccepted
    streamDeliveries += o.streamDeliveries
    withinMinute += o.withinMinute
    withinHalfHour += o.withinHalfHour
    overHour += o.overHour
    batchedAccepted += o.batchedAccepted
    acceptedInHorizon += o.acceptedInHorizon
    duplicateAccounts += o.duplicateAccounts
    sharedDevices += o.sharedDevices
    sharedEmails += o.sharedEmails
    recycledPhones += o.recycledPhones
    crmEmails += o.crmEmails
    junkEmails += o.junkEmails
    crmPhones += o.crmPhones
    junkPhones += o.junkPhones
    webDevices += o.webDevices
    cookieChurns += o.cookieChurns
    updates += o.updates
    lateUpdates += o.lateUpdates
    outOfOrderUpdates += o.outOfOrderUpdates
    bots += o.bots
    botEvents += o.botEvents
    overtaking += o.overtaking
    skewedAccepted += o.skewedAccepted
    overDay += o.overDay
    appPrimaryMobile += o.appPrimaryMobile
    appPrimaryOptIns += o.appPrimaryOptIns
    webPrimaryMobile += o.webPrimaryMobile
    webPrimaryOptIns += o.webPrimaryOptIns
    orders += o.orders
    cancelledOrders += o.cancelledOrders
    orderLines += o.orderLines
    returnedLines += o.returnedLines
    TickIntervals.foreach { i =>
      val a = ticks(i)
      val b = o.ticks(i)
      a.indices.foreach(j => a(j) += b(j))
      late(i) += o.late(i)
    }

  end merge

  private def ratio(a: Long, b: Long): Double =
    if b == 0 then
      0.0
    else
      a.toDouble / b

  /** The share of people's behavioural events (bots aside) of the most active tenth of people */
  def top10EventShare: Double =
    var left  = math.max(1L, people / 10)
    var taken = 0L
    activity
      .toSeq
      .sortBy(-_._1)
      .foreach { (events, n) =>
        val k = math.min(left, n)
        taken += k * events
        left -= k
      }
    ratio(taken, behavioural - botEvents)

  def emptyTickShare(intervalSec: Long): Double =
    val t = ticks(intervalSec)
    ratio(t.count(_ == 0).toLong, t.length.toLong)

  /** The statistics recorded in the manifest and checked against [[CdpGenTargets]] */
  def observed: Seq[(String, Double)] = Seq(
    "people"                     -> people.toDouble,
    "known_share"                -> ratio(knownPeople, people),
    "anonymous_only_share"       -> ratio(activePeople - identifiedPeople, activePeople),
    "keys_per_person"            -> ratio(identityKeys, people),
    "snapshot_events_per_person" -> ratio(snapshotEvents, people),
    "stream_events_per_day"      -> streamAccepted.toDouble / params.horizonDays,
    "horizon_dormant_share"      -> ratio(people - horizonActive, people),
    "top10_event_share"          -> top10EventShare,
    "cart_session_rate"          -> ratio(cartSessions, sessions),
    "cart_to_purchase_rate"      -> ratio(purchaseSessions, cartSessions),
    "checkout_to_purchase_rate"  -> ratio(purchaseSessions, checkoutSessions),
    "session_conversion_rate"    -> ratio(purchaseSessions, sessions),
    "session_length_sec_mean"    -> ratio(sessionSecSum, sessions),
    "email_opt_in_rate"          -> ratio(emailOptIns, knownWithEmail),
    "push_opt_in_rate"           -> ratio(pushOptIns, knownWithMobile),
    "email_open_rate"            -> ratio(emailOpens, emailSends),
    "email_click_rate"           -> ratio(emailClicks, emailSends),
    "email_unsubscribe_rate"     -> ratio(emailUnsubs, emailSends),
    "push_open_rate"             -> ratio(pushOpens, pushSends),
    "delay_within_1m_share"      -> ratio(withinMinute, streamAccepted),
    "delay_within_30m_share"     -> ratio(withinHalfHour, streamAccepted),
    "delay_over_1h_share"        -> ratio(overHour, streamAccepted),
    "mobile_batch_share"         -> ratio(batchedAccepted, streamAccepted),
    "duplicate_rate"             -> ratio(streamDeliveries - streamAccepted, streamDeliveries),
    "late_share_5m"              -> ratio(late(300), acceptedInHorizon),
    "late_share_1h"              -> ratio(late(3600), acceptedInHorizon),
    "empty_tick_share_1m"        -> emptyTickShare(60),
    "empty_tick_share_5m"        -> emptyTickShare(300),
    "empty_tick_share_1h"        -> emptyTickShare(3600),
    "duplicate_account_share"    -> ratio(duplicateAccounts, knownPeople),
    "shared_device_share"        -> ratio(sharedDevices, knownPeople),
    "shared_email_share"         -> ratio(sharedEmails, knownPeople),
    "recycled_phone_share"       -> ratio(recycledPhones, knownPeople),
    "junk_email_share"           -> ratio(junkEmails, crmEmails),
    "junk_phone_share"           -> ratio(junkPhones, crmPhones),
    "cookie_churns_per_web_device_month" ->
      ratio(cookieChurns, webDevices) * 30 /
      (CdpGen.HistoryDays + params.horizonDays),
    "attribute_updates_per_customer_week" -> ratio(updates, knownPeople) * 7 / params.horizonDays,
    "attribute_update_late_share"         -> ratio(lateUpdates, updates),
    "attribute_update_out_of_order_share" -> ratio(outOfOrderUpdates, updates),
    "delay_over_1d_share"                 -> ratio(overDay, streamAccepted),
    "arrival_out_of_order_share"          -> ratio(overtaking, streamAccepted),
    "skewed_event_share"                  -> ratio(skewedAccepted, streamAccepted),
    "bot_share"                           -> ratio(bots, people),
    "bot_event_share"                     -> ratio(botEvents, behavioural),
    "push_opt_in_rate_app_primary"        -> ratio(appPrimaryOptIns, appPrimaryMobile),
    "push_opt_in_rate_web_primary"        -> ratio(webPrimaryOptIns, webPrimaryMobile),
    "lines_per_order"                     -> ratio(orderLines, orders),
    "order_cancel_share"                  -> ratio(cancelledOrders, orders),
    "line_return_share"                   -> ratio(returnedLines, orderLines)
  )

  /** An order of `lines` lines, cancelled or with `returned` of its lines returned */
  def addOrder(lines: Int, cancelled: Boolean, returned: Int): Unit =
    orders += 1
    orderLines += lines
    if cancelled then
      cancelledOrders += 1
    returnedLines += returned

end CdpGenStats

object CdpGenStats:
  /** The batch intervals whose ticks and late events the statistics count */
  val TickIntervals: Seq[Long] = Seq(60L, 300L, 3600L)

/**
  * A target statistic of generated data: the generator is calibrated so that `observed` is within
  * `tolerance` of `value` at the calibration scale. `source` says where the value comes from:
  * published aggregate figures (cited, never rows) or a stated modelling assumption
  */
case class CdpGenTarget(name: String, value: Double, tolerance: Double, source: String)

object CdpGenTargets:
  private val baymard =
    "Baymard Institute, cart abandonment rate (70.22%, average of 50 studies): https://baymard.com/lists/cart-abandonment-rate"

  private val littledata =
    "Littledata, average ecommerce benchmarks for Shopify stores (add-to-cart 7.6%, checkout completion 46%, session conversion 1.4%): https://www.littledata.io/average-website-performance"

  private val dynamicYield =
    "Dynamic Yield benchmarks reported by Smart Insights (add-to-cart 6.8%, conversion 2.9%): https://www.smartinsights.com/ecommerce/ecommerce-analytics/ecommerce-conversion-rates/"

  private val mailchimp =
    "Mailchimp email marketing benchmarks, all industries (open 35.63%, click 2.62%, unsubscribe 0.22%): https://mailchimp.com/resources/email-marketing-benchmarks/"

  private val airship =
    "Airship 2025 mobile app push notification benchmarks (median opt-in 49-60%, median direct open 3.1-3.4%): https://growth.airship.com/rs/313-QPJ-195/images/Airship-2025-Push-Notification-Benchmarks-EN.pdf"

  private val assumption = "assumption of the cdp-bench model (spec/cdp-bench/REFERENCE.md)"

  /** The targets, checked at [[calibrationScale]] by `CdpGenTest` */
  val targets: Seq[CdpGenTarget] = Seq(
    CdpGenTarget("known_share", 0.70, 0.02, assumption),
    CdpGenTarget("anonymous_only_share", 0.25, 0.04, assumption),
    CdpGenTarget(
      "snapshot_events_per_person",
      10.0,
      1.5,
      "cdp-bench scale: sf1 = 1M people, 10M historical events"
    ),
    CdpGenTarget("top10_event_share", 0.45, 0.10, s"${assumption}; heavy-tailed customer activity"),
    CdpGenTarget("cart_session_rate", 0.07, 0.01, s"${littledata}; ${dynamicYield}"),
    CdpGenTarget("cart_to_purchase_rate", 0.30, 0.05, baymard),
    CdpGenTarget("checkout_to_purchase_rate", 0.46, 0.06, littledata),
    CdpGenTarget("session_conversion_rate", 0.021, 0.006, s"${littledata}; ${dynamicYield}"),
    CdpGenTarget("email_opt_in_rate", 0.60, 0.03, assumption),
    CdpGenTarget("push_opt_in_rate", 0.50, 0.04, airship),
    CdpGenTarget("email_open_rate", 0.356, 0.03, mailchimp),
    CdpGenTarget("email_click_rate", 0.026, 0.008, mailchimp),
    CdpGenTarget("email_unsubscribe_rate", 0.0022, 0.002, mailchimp),
    CdpGenTarget("push_open_rate", 0.032, 0.015, airship),
    CdpGenTarget("delay_within_1m_share", 0.83, 0.05, assumption),
    CdpGenTarget("delay_within_30m_share", 0.92, 0.04, assumption),
    CdpGenTarget("mobile_batch_share", 0.05, 0.03, assumption),
    CdpGenTarget("duplicate_rate", 0.015, 0.006, assumption),
    CdpGenTarget("duplicate_account_share", 0.03, 0.008, assumption),
    CdpGenTarget("shared_device_share", 0.04, 0.01, s"${assumption}; household devices"),
    CdpGenTarget("shared_email_share", 0.016, 0.006, s"${assumption}; household emails"),
    CdpGenTarget("recycled_phone_share", 0.0105, 0.005, assumption),
    CdpGenTarget("junk_email_share", 0.005, 0.003, assumption),
    CdpGenTarget("junk_phone_share", 0.01, 0.006, assumption),
    CdpGenTarget("cookie_churns_per_web_device_month", 1.0, 0.1, assumption),
    CdpGenTarget("attribute_updates_per_customer_week", 0.065, 0.012, assumption),
    CdpGenTarget("attribute_update_late_share", 0.16, 0.05, assumption),
    CdpGenTarget("delay_over_1d_share", 0.001, 0.0009, s"${assumption}; the late tail"),
    CdpGenTarget("skewed_event_share", 0.025, 0.015, s"${assumption}; device clock skew"),
    CdpGenTarget("bot_event_share", 0.05, 0.035, s"${assumption}; crawler traffic"),
    CdpGenTarget("push_opt_in_rate_app_primary", 0.55, 0.05, s"${assumption}; ${airship}"),
    CdpGenTarget("push_opt_in_rate_web_primary", 0.30, 0.06, assumption),
    CdpGenTarget("order_cancel_share", 0.02, 0.01, assumption),
    CdpGenTarget("line_return_share", 0.10, 0.03, assumption)
  )

  /** The scale the targets are checked at: 10K people, generated in memory */
  val calibrationScale: Double = 0.01

end CdpGenTargets
