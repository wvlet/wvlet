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

import wvlet.lang.api.StatusCode

/**
  * One row of the `audience_rules` table: one value of one condition of one group of an audience.
  * An audience is an Or of its groups, a group an And of its conditions, and a condition matches
  * when any of its rows does. `kind` is `attribute` (the profile's `attribute` equals `value`),
  * `events` (at least `minCount` profile events of `eventSource` and `eventType`, `""` for any, in
  * the last `windowSec` seconds, or ever when 0; only events keyed by a `keyType` identity key when
  * set, and only events later than the time of the profile's `afterAttribute` value when set),
  * `computed` (the profile's computed `attribute` has the text value `value`, or at least
  * `minCount` when `value` is `""`), or `audience` (a member of `ref`); `negate` flips the
  * condition. See spec/cdp-bench/README.md
  */
case class CdpAudienceRule(
    audience: String,
    grp: Int,
    cond: Int,
    kind: String,
    negate: Boolean = false,
    attribute: String = "",
    value: String = "",
    eventSource: String = "",
    eventType: String = "",
    windowSec: Long = 0,
    minCount: Long = 0,
    ref: String = "",
    keyType: String = "",
    afterAttribute: String = ""
):
  def withAudience(name: String): CdpAudienceRule = copy(audience = name)
  def withGrp(g: Int): CdpAudienceRule            = copy(grp = g)
  def withCond(c: Int): CdpAudienceRule           = copy(cond = c)
  def withKind(k: String): CdpAudienceRule        = copy(kind = k)
  def withNegate(n: Boolean): CdpAudienceRule     = copy(negate = n)
  def withAttribute(a: String): CdpAudienceRule   = copy(attribute = a)
  def withValue(v: String): CdpAudienceRule       = copy(value = v)
  def withEventSource(s: String): CdpAudienceRule = copy(eventSource = s)
  def withEventType(t: String): CdpAudienceRule   = copy(eventType = t)
  def withWindowSec(sec: Long): CdpAudienceRule   = copy(windowSec = sec)
  def withMinCount(n: Long): CdpAudienceRule      = copy(minCount = n)
  def withRef(r: String): CdpAudienceRule         = copy(ref = r)
  def withKeyType(k: String): CdpAudienceRule     = copy(keyType = k)

  def withAfterAttribute(a: String): CdpAudienceRule = copy(afterAttribute = a)

end CdpAudienceRule

/**
  * A candidate condition for generated audiences and how many identity keys met it at the origin, a
  * row of the `cdp_audience_candidates` model. The `population` row counts the keys
  */
case class CdpAudienceCandidate(
    kind: String,
    attribute: String,
    value: String,
    eventSource: String,
    eventType: String,
    windowSec: Long,
    minCount: Long,
    members: Long
)

object CdpAudienceRules:
  /** The event sources of the `cdp_event_sources` model; an events condition names one or `""` */
  val eventSources: Set[String] = Set("", "web", "app", "email", "orders")

  /** The identity key types an events condition may require of an event's key */
  val keyTypes: Set[String] = Set("", "customer_id", "anonymous_id")

  /** The profile attributes whose value time bounds an events condition (`<attribute>_sec`) */
  val timedAttributes: Set[String] = Set("", "email_opt_in")

  /** The profile attributes an attribute condition may test, as text */
  val attributes: Set[String] = Set("lifecycle_stage", "country", "email_opt_in", "push_opt_in")

  private def attr(a: String, grp: Int, cond: Int, attribute: String, value: String) =
    CdpAudienceRule(a, grp, cond, "attribute", attribute = attribute, value = value)

  private def events(
      a: String,
      grp: Int,
      cond: Int,
      source: String,
      eventType: String,
      windowSec: Long,
      minCount: Long,
      negate: Boolean = false,
      keyType: String = "",
      afterAttribute: String = ""
  ) = CdpAudienceRule(
    a,
    grp,
    cond,
    "events",
    negate = negate,
    eventSource = source,
    eventType = eventType,
    windowSec = windowSec,
    minCount = minCount,
    keyType = keyType,
    afterAttribute = afterAttribute
  )

  private def ref(a: String, grp: Int, cond: Int, target: String) = CdpAudienceRule(
    a,
    grp,
    cond,
    "audience",
    ref = target
  )

  /**
    * The audiences every run has: the journeys enter, convert, and exit on `cart_known`,
    * `cart_email`, `purchased`, and `unsubscribed` (see `cdp_journey_audiences`), and the oracle
    * implements all of them
    */
  def base(windowSec: Long): Seq[CdpAudienceRule] = Seq(
    events("cart_recent", 1, 1, "", "add_to_cart", windowSec, 1),
    attr("email_reachable", 1, 1, "lifecycle_stage", "new"),
    attr("email_reachable", 1, 1, "lifecycle_stage", "active"),
    attr("email_reachable", 1, 2, "email_opt_in", "true"),
    attr("reachable", 1, 1, "email_opt_in", "true"),
    attr("reachable", 2, 1, "push_opt_in", "true"),
    events("reachable", 2, 2, "app", "", 0, 1),
    events("cart_known", 1, 1, "", "add_to_cart", windowSec, 1, keyType = "customer_id"),
    events("purchased", 1, 1, "orders", "", windowSec, 1),
    // An unsubscribe counts unless the profile opted in again at or after it
    events("unsubscribed", 1, 1, "email", "email_unsubscribe", 0, 1),
    attr("unsubscribed", 1, 2, "email_opt_in", "true").withNegate(true),
    events(
      "unsubscribed",
      2,
      1,
      "email",
      "email_unsubscribe",
      0,
      1,
      afterAttribute = "email_opt_in"
    ),
    ref("cart_email", 1, 1, "cart_recent"),
    ref("cart_email", 1, 2, "email_reachable"),
    ref("cart_email", 1, 3, "unsubscribed").withNegate(true)
  )

  /** The number of base audiences */
  val baseCount: Int = names(base(0)).size

  /** Audience names in rule order */
  def names(rules: Seq[CdpAudienceRule]): Seq[String] = rules.map(_.audience).distinct

  /**
    * Refuse rules the evaluation flow can't evaluate: an unknown kind or attribute (`computed`
    * names one of `computedAttributes`), a condition mixing kinds, a group without a positive
    * condition, or a reference to an unknown audience or to one that has references itself
    */
  def validate(
      rules: Seq[CdpAudienceRule],
      computedAttributes: Set[String] =
        CdpComputedAttributes.names(CdpComputedAttributes.base(0)).toSet
  ): Unit =
    def fail(msg: String): Nothing = throw StatusCode.INVALID_ARGUMENT.newException(msg)
    if rules.isEmpty then
      fail("no audience rules")
    val referencing = rules.filter(_.kind == "audience").map(_.audience).toSet
    val known       = names(rules).toSet
    rules.foreach { r =>
      val text = Seq(
        r.audience,
        r.kind,
        r.attribute,
        r.value,
        r.eventSource,
        r.eventType,
        r.ref,
        r.keyType,
        r.afterAttribute
      )
      if text.exists(_.contains("'")) then
        fail(s"audience rule ${r} contains a quote")
      r.kind match
        case "attribute" if !attributes.contains(r.attribute) =>
          fail(s"audience ${r.audience} tests unknown attribute ${r.attribute}")
        case "events" if r.minCount < 1 || r.windowSec < 0 =>
          fail(s"audience ${r.audience} counts events with min_count < 1 or a negative window")
        case "events" if !eventSources.contains(r.eventSource) =>
          fail(s"audience ${r.audience} counts unknown event source ${r.eventSource}")
        case "events" if !keyTypes.contains(r.keyType) =>
          fail(s"audience ${r.audience} counts events of unknown key type ${r.keyType}")
        case "events" if !timedAttributes.contains(r.afterAttribute) =>
          fail(s"audience ${r.audience} bounds events by untimed attribute ${r.afterAttribute}")
        case "computed" if !computedAttributes.contains(r.attribute) =>
          fail(s"audience ${r.audience} tests unknown computed attribute ${r.attribute}")
        case "audience" if !known.contains(r.ref) || referencing.contains(r.ref) =>
          fail(s"audience ${r.audience} references ${r.ref}, unknown or itself referencing")
        case "attribute" | "events" | "computed" | "audience" =>
        case other                                            =>
          fail(s"audience ${r.audience} has unknown condition kind ${other}")
    }
    rules
      .groupBy(r => (r.audience, r.grp, r.cond))
      .foreach { (k, rs) =>
        if rs.map(r => (r.kind, r.negate)).distinct.size > 1 then
          fail(s"condition ${k} mixes kinds or negation")
        if rs.head.kind != "attribute" && rs.size > 1 then
          fail(s"condition ${k} has several rows; only attribute conditions list values")
      }
    rules
      .groupBy(r => (r.audience, r.grp))
      .foreach { (k, rs) =>
        if rs.forall(_.negate) then
          fail(s"group ${k} has no positive condition")
      }

  end validate

  /** A Wvlet statement that saves the rules to `cdp.main.audience_rules` */
  def saveStatement(rules: Seq[CdpAudienceRule]): String =
    def q(s: String): String = s"'${s}'"
    val rows                 = rules.map(r =>
      Seq(
        q(r.audience),
        r.grp.toString,
        r.cond.toString,
        q(r.kind),
        r.negate.toString,
        q(r.attribute),
        q(r.value),
        q(r.eventSource),
        q(r.eventType),
        r.windowSec.toString,
        r.minCount.toString,
        q(r.ref),
        q(r.keyType),
        q(r.afterAttribute)
      ).mkString("[", ", ", "]")
    )
    s"""from [
       |  ${rows.mkString(",\n  ")}
       |] as t(audience, grp, cond, kind, negate, attribute, value, event_source, event_type,
       |  window_sec, min_count, ref, key_type, after_attribute)
       |save to cdp.main.audience_rules""".stripMargin

  // One condition of a generated audience, with its estimated share of profiles. `family` is what
  // the condition counts or tests (thresholds of one family nest, so they aren't independent)
  private case class Cond(
      rows: (String, Int, Int) => CdpAudienceRule,
      share: Double,
      key: String,
      family: String
  )

  // A generated audience: its rules, estimated share, key, and the families of its conditions
  private case class Pick(
      rules: String => Seq[CdpAudienceRule],
      share: Double,
      key: String,
      families: Set[String]
  )

  /** The smallest and largest target share of generated audiences */
  val minShare: Double = 0.001
  val maxShare: Double = 0.3

  /**
    * The base audiences plus `n - 4` generated ones, curated from candidate counts so their sizes
    * spread from about 0.1% to 30% of profiles. Generated audience `i` targets a share log-spaced
    * in [[minShare]]..[[maxShare]] and takes the unused definition of its family whose estimated
    * share is closest in log scale. Families cycle: one event count; an attribute and an event
    * count; an Or of two event counts; one attribute; a reference to an earlier generated audience
    * without an event count. Shares of compound audiences assume independent conditions, so sizes
    * are approximate. The result depends only on the candidates, so every strategy and interval of
    * a dataset gets the same rules
    */
  def curated(
      n: Int,
      windowSec: Long,
      candidates: Seq[CdpAudienceCandidate]
  ): Seq[CdpAudienceRule] =
    val baseRules = base(windowSec)
    if n < baseCount then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"a run needs at least the ${baseCount} base audiences, not ${n}")
    val m = n - baseCount
    if m == 0 then
      return baseRules
    val population = candidates.find(_.kind == "population").map(_.members).getOrElse(0L)
    if population == 0 then
      throw StatusCode.INVALID_ARGUMENT.newException("no population to curate audiences from")
    def share(c: CdpAudienceCandidate): Double   = c.members.toDouble / population
    def usable(c: CdpAudienceCandidate): Boolean =
      val s = share(c)
      s >= minShare / 2 && s <= 0.9
    val attrConds = candidates
      .filter(c => c.kind == "attribute" && usable(c))
      .sortBy(c => (c.attribute, c.value))
      .map(c =>
        Cond(
          (a, g, k) => attr(a, g, k, c.attribute, c.value),
          share(c),
          s"a:${c.attribute}=${c.value}",
          s"a:${c.attribute}"
        )
      )
    val eventConds = candidates
      .filter(c => c.kind == "events" && usable(c))
      .sortBy(c => (c.eventSource, c.eventType, c.windowSec, c.minCount))
      .map(c =>
        Cond(
          (a, g, k) => events(a, g, k, c.eventSource, c.eventType, c.windowSec, c.minCount),
          share(c),
          s"e:${c.eventSource}/${c.eventType}/${c.windowSec}/${c.minCount}",
          s"e:${c.eventSource}/${c.eventType}/${c.windowSec}"
        )
      )
    if eventConds.isEmpty then
      throw StatusCode.INVALID_ARGUMENT.newException("no event counts to curate audiences from")
    val used      = collection.mutable.Set.empty[String]
    val generated = collection.mutable.ArrayBuffer.empty[(String, Pick)]
    def distance(s: Double, t: Double): Double = math.abs(math.log(math.max(s, 1e-9) / t))
    def best(picks: Iterator[Pick], t: Double): Option[Pick] =
      picks
        .filterNot(p => used.contains(p.key))
        .foldLeft(Option.empty[Pick]) { (b, p) =>
          if b.forall(x => distance(p.share, t) < distance(x.share, t)) then
            Some(p)
          else
            b
        }
    def single(cs: Seq[Cond]): Iterator[Pick] = cs
      .iterator
      .map(c => Pick(a => Seq(c.rows(a, 1, 1)), c.share, c.key, Set(c.family)))
    def andPairs: Iterator[Pick] =
      for
        x <- attrConds.iterator
        y <- eventConds.iterator
      yield Pick(
        a => Seq(x.rows(a, 1, 1), y.rows(a, 1, 2)),
        x.share * y.share,
        s"${x.key}&${y.key}",
        Set(x.family, y.family)
      )
    def orPairs: Iterator[Pick] =
      for
        (x, i) <- eventConds.iterator.zipWithIndex
        y      <- eventConds.iterator.drop(i + 1)
        if x.family != y.family
      yield Pick(
        a => Seq(x.rows(a, 1, 1), y.rows(a, 2, 1)),
        1 - (1 - x.share) * (1 - y.share),
        s"${x.key}|${y.key}",
        Set(x.family, y.family)
      )
    def refPairs: Iterator[Pick] =
      for
        (g, gp) <- generated.iterator
        y       <- eventConds.iterator
        if !gp.families.contains(y.family)
      yield Pick(
        a => Seq(ref(a, 1, 1, g), y.rows(a, 1, 2).withNegate(true)),
        gp.share * (1 - y.share),
        s"r:${g}&!${y.key}",
        gp.families + y.family
      )
    val out = collection.mutable.ArrayBuffer.from(baseRules)
    for i <- 0 until m do
      val t =
        if m == 1 then
          0.03
        else
          minShare * math.pow(maxShare / minShare, i.toDouble / (m - 1))
      val family =
        i % 5 match
          case 0 =>
            single(eventConds)
          case 1 =>
            andPairs
          case 2 =>
            orPairs
          case 3 =>
            single(attrConds)
          case _ =>
            refPairs
      val name = f"g${i + 1}%03d"
      val pick = best(family, t).orElse(best(single(eventConds), t))
      val p    = pick.getOrElse(
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"only ${baseCount + i} audiences can be curated from the dataset, not ${n}"
          )
      )
      used += p.key
      out ++= p.rules(name)
      // Only audiences without references may be referenced
      if !p.key.startsWith("r:") then
        generated += name -> p
    end for
    val rules = out.toSeq
    validate(rules)
    rules

  end curated

end CdpAudienceRules
