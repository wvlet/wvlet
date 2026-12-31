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

import java.time.ZoneOffset

/**
  * Checks that the strategies of a run agree: every output table, the statistics, and the journey
  * tick, by rows or by fingerprint
  */
object CdpChecks:
  // Values as text, so the hand-written CSVs compare with engine values of any numeric type
  def text(rows: Seq[Seq[Any]]): Seq[Seq[String]] = rows.map(_.map(v => String.valueOf(v)))

  def journeyState(a: CdpBenchArm, at: String = ""): Seq[Seq[String]] = text(
    a.rows(s"""from cdp.main.journey_state ${at}
         |select customer_id, state, entered_sec, wait_until_sec, exited_sec, goal_sec
         |order by customer_id""".stripMargin)
  )

  def cartCustomers(a: CdpBenchArm, at: String = ""): Seq[Seq[String]] = text(
    a.rows(s"from cdp.main.cart_customers ${at}\nselect customer_id\norder by customer_id")
  )

  def profiles(a: CdpBenchArm): Seq[Seq[String]] = text(a.rows("""from cdp.main.profiles
        |select profile_id, customer_id, email, country, lifecycle_stage, email_opt_in, push_opt_in,
        |  email_opt_in_sec
        |order by profile_id""".stripMargin))

  /** Profile events as (event source, profile id, its event ids sorted and joined by spaces) */
  def profileEvents(a: CdpBenchArm): Seq[Seq[String]] = groupProfileEvents(
    text(a.rows("""from cdp_profile_events
        |select event_source, profile_id, event_id""".stripMargin))
  )

  /** The event sources of the audience build, one behavior table each */
  val behaviors: Seq[String] = Seq("web", "app", "email", "orders")

  /** A behavior table as (profile id, event id) rows */
  def behavior(a: CdpBenchArm, name: String): Seq[Seq[String]] = text(
    a.rows(
      s"from cdp.main.behavior_${name}\nselect profile_id, event_id\norder by profile_id, event_id"
    )
  )

  /** Activities as (profile id, activity index, behavior, event id) rows */
  def activities(a: CdpBenchArm): Seq[Seq[String]] = text(a.rows("""from cdp.main.activities
        |select profile_id, activity_index, behavior, event_id
        |order by profile_id, activity_index, behavior, event_id""".stripMargin))

  /**
    * Activities as (profile id, its activities as `index:behavior:event_id` joined by spaces), as
    * `expected/activities.csv` lists them
    */
  def activitiesShown(a: CdpBenchArm): Seq[Seq[String]] = activities(a)
    .groupBy(_(0))
    .toSeq
    .sortBy(_._1)
    .map((p, rows) => Seq(p, rows.map(r => s"${r(1)}:${r(2)}:${r(3)}").mkString(" ")))

  /** (event source, profile id, event id) rows as [[profileEvents]] shows them */
  def groupProfileEvents(rows: Seq[Seq[String]]): Seq[Seq[String]] = rows
    .groupBy(r => (r(0), r(1)))
    .toSeq
    .sortBy(_._1)
    .map { case ((s, p), rows) =>
      Seq(s, p, rows.map(_(2)).sorted.mkString(" "))
    }

  /** Computed attributes as (profile id, attribute, number, text) rows */
  def attributesComputed(a: CdpBenchArm): Seq[Seq[String]] = text(
    a.rows("""from cdp.main.profile_attributes_computed
        |select profile_id, attribute, num_value, text_value
        |order by profile_id, attribute""".stripMargin)
  )

  /**
    * Computed attributes as the expected files show them: (profile id, its `attribute=value` pairs
    * by attribute, joined by spaces), with times as UTC `HH:mm:ss` and a most frequent value as
    * `value:count`
    */
  def attributesShown(a: CdpBenchArm): Seq[Seq[String]] =
    val functions = a.run.computedAttributes.map(d => d.attribute -> d.function).toMap
    val time      = java.time.format.DateTimeFormatter.ofPattern("HH:mm:ss")
    attributesComputed(a)
      .groupBy(_(0))
      .toSeq
      .sortBy(_._1)
      .map { (p, rows) =>
        val values = rows
          .sortBy(_(1))
          .map { r =>
            val v =
              functions(r(1)) match
                case "first_time" | "last_time" =>
                  java.time.LocalDateTime.ofEpochSecond(r(2).toLong, 0, ZoneOffset.UTC).format(time)
                case "most_frequent" =>
                  s"${r(3)}:${r(2)}"
                case _ =>
                  r(2)
            s"${r(1)}=${v}"
          }
        Seq(p, values.mkString(" "))
      }

  def audienceMembers(a: CdpBenchArm): Seq[Seq[String]] = text(
    a.rows(
      "from cdp.main.audience_members\nselect audience, profile_id\norder by audience, profile_id"
    )
  )

  /** Membership changes of every epoch so far, as (epoch, audience, profile id, change) */
  def audienceChanges(a: CdpBenchArm): Seq[Seq[String]] = text(
    a.rows("""from cdp.main.audience_changes
        |select epoch, audience, profile_id, change
        |order by epoch, audience, profile_id, change""".stripMargin)
  )

  def intents(a: CdpBenchArm): Seq[Seq[String]] = text(
    a.rows("from cdp.main.intents\nselect epoch, customer_id, action\norder by epoch, customer_id")
  )

  def recoveryState(a: CdpBenchArm): Seq[Seq[String]] = text(a.rows("""from cdp.main.recovery_state
        |select customer_id, state, entered_sec, next_sec, exited_sec
        |order by customer_id""".stripMargin))

  def recoveryIntents(a: CdpBenchArm): Seq[Seq[String]] = text(
    a.rows("""from cdp.main.recovery_intents
        |select epoch, customer_id, action, status
        |order by epoch, customer_id""".stripMargin)
  )

  /** A table's rows in its compared columns ([[outputColumns]]), sorted by them */
  def compared(a: CdpBenchArm, table: String): Seq[Seq[String]] =
    val cols = outputColumns.toMap.apply(table).mkString(", ")
    text(a.rows(s"from cdp.main.${table}\nselect ${cols}\norder by ${cols}"))

  def events(a: CdpBenchArm): Seq[Seq[String]] = text(a.rows("""from cdp.main.events
        |select event_id, customer_id, event_type, campaign_id, event_sec, arrival_sec, sealed_epoch,
        |  is_late
        |order by event_id""".stripMargin))

  def identityMap(a: CdpBenchArm): Seq[Seq[String]] = text(a.rows("""from cdp.main.identity_map
        |select key_type, key_value, node, component_id
        |order by node""".stripMargin))

  def idLookup(a: CdpBenchArm): Seq[Seq[String]] = text(a.rows("""from cdp.main.id_lookup
        |select id, id_type, canonical_id
        |order by id_type, id""".stripMargin))

  def persistentIds(a: CdpBenchArm): Seq[Seq[String]] = text(
    a.rows("""from cdp.main.persistent_id_lookup
      |select id, id_type, persistent_id
      |order by id_type, id""".stripMargin)
  )

  def eventsEnriched(a: CdpBenchArm): Seq[Seq[String]] = text(
    a.rows("""from cdp.main.events_enriched
      |select event_id, anonymous_id, customer_id, canonical_id
      |order by event_id""".stripMargin)
  )

  def unifyMaster(a: CdpBenchArm): Seq[Seq[String]] = text(a.rows("""from cdp.main.unify_master
      |select canonical_id, persistent_id, customer_id, ids, first_seen_sec
      |order by canonical_id""".stripMargin))

  def sourceKeyStats(a: CdpBenchArm): Seq[Seq[String]] = text(
    a.rows("""from cdp_unify_source_key_stats
      |select source, key_type, key_rows, distinct_ids
      |order by source, key_type""".stripMargin)
  )

  def resultKeyStats(a: CdpBenchArm): Seq[Seq[String]] = text(
    a.rows("""from cdp_unify_result_key_stats
      |select id_type, ids, canonical_ids, max_ids_per_canonical
      |order by id_type""".stripMargin)
  )

  /** Identity edges whose ends have different canonical ids (each edge once) */
  def unconvergedEdges(a: CdpBenchArm): Long =
    a.rows("from cdp.main.identity_conflicts\nagg _.count as n").head.head.toString.toLong / 2

  /** Components of the reference that a strategy's identity map splits over several ids */
  def splitPersons(ref: CdpBenchArm, a: CdpBenchArm): Long =
    val ids = identityMap(a).map(r => r(2) -> r(3)).toMap
    identityMap(ref).groupBy(_(3)).values.count(c => c.map(r => ids(r(2))).distinct.size > 1)

  /** Components as (component id, its nodes sorted and joined by spaces), ordered by id */
  def components(a: CdpBenchArm): Seq[Seq[String]] = identityMap(a)
    .groupBy(_(3))
    .toSeq
    .sortBy(_._1)
    .map((c, rows) => Seq(c, rows.map(_(2)).sorted.mkString(" ")))

  def cartWindow(a: CdpBenchArm): Seq[Seq[String]] = text(a.rows("""from cdp.main.cart_window
        |select key_type, key_value, last_sec
        |order by key_type, key_value""".stripMargin))

  /** Every output a strategy must agree on with the reference after epoch `e`, by name */
  def outputs(a: CdpBenchArm, e: CdpEpoch): Seq[(String, Any)] =
    // In pipeline order, so the first table that differs is the closest to the cause
    Seq(
      "events"                 -> events(a),
      "identity_map"           -> identityMap(a),
      "id_lookup"              -> idLookup(a),
      "unify_source_key_stats" -> sourceKeyStats(a),
      "unify_result_key_stats" -> resultKeyStats(a),
      "persistent_id_lookup"   -> persistentIds(a),
      "events_enriched"        -> eventsEnriched(a),
      "unify_master"           -> unifyMaster(a),
      "cart_window"            -> cartWindow(a),
      "cart_customers"         -> cartCustomers(a),
      "profiles"               -> profiles(a)
    ) ++ behaviors.map(b => s"behavior_${b}" -> behavior(a, b)) ++
      Seq("product_catalog", "campaign_catalog", "order_line_state").map(t =>
        t -> compared(a, t)
      ) ++
      Seq(
        "activities"                  -> activities(a),
        "profile_attributes_computed" -> attributesComputed(a),
        "audience_members"            -> audienceMembers(a),
        "audience_changes"            -> audienceChanges(a),
        "journey_state"               -> journeyState(a),
        "intents"                     -> intents(a),
        "recovery_state"              -> recoveryState(a),
        "recovery_intents"            -> recoveryIntents(a),
        "stats"                       -> a.stats(e)
      )

  /**
    * Fail unless every arm's outputs equal the reference's after epoch `e`, naming the first table
    * and row that differ. Returns the reference's outputs
    */
  def assertAgree(ref: CdpBenchArm, arms: Seq[CdpBenchArm], e: CdpEpoch): Seq[(String, Any)] =
    val want = outputs(ref, e)
    arms.foreach { a =>
      outputs(a, e)
        .zip(want)
        .foreach { case ((name, got), (_, w)) =>
          if got != w then
            val (g, r) = (asRows(got), asRows(w))
            val row    = g.diff(r).headOption.orElse(r.diff(g).headOption)
            throw AssertionError(
              s"${a.arm} differs from ${ref.arm} at epoch ${e.epoch} in ${name}: ${g.size} vs ${r
                  .size} rows, first difference ${row.getOrElse("in order")}"
            )
        }
    }
    want

  /**
    * An arm's insert statistics of run `epoch`: the customer counts, and each segment's size,
    * sorted
    */
  def insertStatistics(a: CdpBenchArm, epoch: Int): (Seq[Long], Seq[(String, Long)]) =
    val customers = a
      .rows(s"from cdp.main.audience_statistics\nwhere epoch = ${epoch}\nselect size")
      .map(_.head.toString.toLong)
    val segments =
      a.rows(s"from cdp.main.segment_statistics\nwhere epoch = ${epoch}\nselect segment, size")
        .map(r => (r(0).toString, r(1).toString.toLong))
        .sorted
    (customers, segments)

  /** The insert statistics an epoch's statistics imply: the profiles, and each audience's size */
  def statisticsOf(stats: Seq[(String, Long)]): (Seq[Long], Seq[(String, Long)]) = (
    stats.filter(_._1 == "profiles_total").map(_._2),
    stats
      .collect {
        case (m, v)
            if m.startsWith("audience_") && !m.startsWith("audience_entered_") &&
              !m.startsWith("audience_exited_") =>
          (m.stripPrefix("audience_"), v)
      }
      .sorted
  )

  /**
    * The outputs of the prep step. B computes them with L0's flows but caps unification, so they
    * equal L0's wherever its cap reaches the fixpoint (the tiny and CI datasets)
    */
  val prepOutputs: Set[String] =
    Set(
      "events",
      "identity_map",
      "id_lookup",
      "unify_source_key_stats",
      "unify_result_key_stats",
      "persistent_id_lookup",
      "events_enriched",
      "unify_master",
      "cart_window",
      "cart_customers",
      "profiles",
      "activities",
      "profile_attributes_computed",
      "product_catalog",
      "campaign_catalog",
      "order_line_state",
      "audience_members",
      "audience_changes"
    ) ++ behaviors.map(b => s"behavior_${b}")

  /** The journey tick's tables and their columns */
  val tickColumns: Seq[(String, Seq[String])] = Seq(
    "journey_tick_state" ->
      Seq("journey", "customer_id", "node", "entered_sec", "left_sec", "outcome"),
    "journey_tick_history" ->
      Seq("epoch", "journey", "customer_id", "kind", "node", "entered_sec", "left_sec", "outcome"),
    "journey_tick_actions" -> Seq("epoch", "journey", "customer_id", "step", "action")
  )

  /** Assert the journey tick's tables of `c` equal `b`'s after epoch `e`, row for row */
  def assertTickAgree(b: CdpBenchArm, c: CdpBenchArm, e: CdpEpoch): Unit = tickColumns.foreach {
    (t, cols) =>
      def rows(a: CdpBenchArm): Seq[Seq[String]] = a
        .rows(s"from cdp.main.${t}\nselect ${cols.mkString(", ")}")
        .map(_.map(String.valueOf))
        .sortBy(_.mkString("\t"))
      if rows(c) != rows(b) then
        throw AssertionError(s"${c.arm} differs from ${b.arm} at epoch ${e.epoch} in ${t}")
  }

  /**
    * The last scoped tick's reach: (customers in its scope, customers with tick state before it,
    * those of them in its scope). Read after the tick, so state customers are those with rows then
    */
  def tickScope(c: CdpBenchArm): (Long, Long, Long) =
    def n(q: String): Long = c.rows(s"${q}\nagg _.count as n").head.head.toString.toLong
    val state              = "from cdp.main.journey_tick_state\nselect distinct customer_id"
    (
      n("from cdp.main.journey_tick_scope"),
      n(state),
      n(
        "from cdp.main.journey_tick_state as s\njoin cdp.main.journey_tick_scope as c" +
          " on s.customer_id = c.customer_id\nselect distinct s.customer_id"
      )
    )

  /** Fail unless `b`'s prep outputs equal the reference's after epoch `e` */
  def assertPrepAgree(ref: CdpBenchArm, b: CdpBenchArm, e: CdpEpoch): Unit =
    val want = outputs(ref, e).filter((n, _) => prepOutputs(n))
    outputs(b, e)
      .filter((n, _) => prepOutputs(n))
      .zip(want)
      .foreach { case ((name, got), (_, w)) =>
        if got != w then
          throw AssertionError(s"${b.arm} differs from ${ref.arm} at epoch ${e.epoch} in ${name}")
      }

  /** The tables and columns of [[outputs]], for fingerprints */
  val outputColumns: Seq[(String, Seq[String])] = Seq(
    "events" ->
      Seq(
        "event_id",
        "anonymous_id",
        "customer_id",
        "session_id",
        "source",
        "event_type",
        "product_id",
        "amount",
        "currency",
        "campaign_id",
        "event_sec",
        "arrival_sec",
        "sealed_epoch",
        "is_late"
      ),
    "identity_map"         -> Seq("key_type", "key_value", "node", "component_id"),
    "id_lookup"            -> Seq("id", "id_type", "canonical_id"),
    "persistent_id_lookup" -> Seq("id", "id_type", "persistent_id"),
    "events_enriched"      -> Seq("event_id", "anonymous_id", "customer_id", "canonical_id"),
    "unify_master" -> Seq("canonical_id", "persistent_id", "customer_id", "ids", "first_seen_sec"),
    "cart_window"  -> Seq("key_type", "key_value", "last_sec"),
    "cart_customers" -> Seq("customer_id"),
    "profiles"       ->
      Seq(
        "profile_id",
        "customer_id",
        "email",
        "country",
        "lifecycle_stage",
        "email_opt_in",
        "push_opt_in",
        "email_opt_in_sec"
      ),
    "behavior_web"                -> Seq("profile_id", "event_id"),
    "behavior_app"                -> Seq("profile_id", "event_id"),
    "behavior_email"              -> Seq("profile_id", "event_id"),
    "behavior_orders"             -> Seq("profile_id", "event_id"),
    "activities"                  -> Seq("profile_id", "activity_index", "behavior", "event_id"),
    "profile_attributes_computed" -> Seq("profile_id", "attribute", "num_value", "text_value"),
    "product_catalog"             ->
      Seq("product_id", "category", "brand", "price_tier", "list_price", "currency", "updated_sec"),
    "campaign_catalog" -> Seq("campaign_id", "channel", "objective", "category", "updated_sec"),
    "order_line_state" ->
      Seq("order_id", "line_no", "product_id", "quantity", "unit_price", "status"),
    "audience_members" -> Seq("audience", "profile_id"),
    "audience_changes" -> Seq("epoch", "audience", "profile_id", "change"),
    "journey_state"    ->
      Seq("customer_id", "state", "entered_sec", "wait_until_sec", "exited_sec", "goal_sec"),
    "intents"          -> Seq("epoch", "customer_id", "action"),
    "recovery_state"   -> Seq("customer_id", "state", "entered_sec", "next_sec", "exited_sec"),
    "recovery_intents" -> Seq("epoch", "customer_id", "action", "status")
  )

  /**
    * Fail unless every arm agrees with the reference after epoch `e`: the same fingerprint of every
    * output table and the same statistics. Cheaper than [[assertAgree]] at scale; when the tables
    * are small, a mismatch is located with [[assertAgree]]
    */
  def assertAgreeByFingerprint(ref: CdpBenchArm, arms: Seq[CdpBenchArm], e: CdpEpoch): Unit =
    def all(a: CdpBenchArm): Seq[(String, Any)] =
      outputColumns.map((t, cols) => t -> a.fingerprint(t, cols)) :+ ("stats" -> a.stats(e))
    val want = all(ref)
    arms.foreach { a =>
      all(a)
        .zip(want)
        .find((g, w) => g != w)
        .foreach { case ((name, got), (_, w)) =>
          val small = want.forall {
            case (_, (n: Long, _)) =>
              n < 100000
            case _ =>
              true
          }
          if small then
            assertAgree(ref, Seq(a), e)
          throw AssertionError(
            s"${a.arm} differs from ${ref.arm} at epoch ${e.epoch} in ${name}: ${got} vs ${w}"
          )
        }
    }

  private def asRows(v: Any): Seq[Any] =
    v match
      case s: Seq[?] =>
        s
      case other =>
        Seq(other)

end CdpChecks
