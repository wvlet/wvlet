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

import wvlet.lang.api.StatusCode

/**
  * One row of the `audience_rules` table: one value of one condition of one group of an audience.
  * An audience is an Or of its groups, a group an And of its conditions, and a condition matches
  * when any of its rows does. `kind` is `attribute` (the profile's `attribute` equals `value`),
  * `events` (at least `minCount` profile events of `eventSource` and `eventType`, `""` for any, in
  * the last `windowSec` seconds, or ever when 0; only events keyed by a `keyType` identity key when
  * set, and only events later than the time of the profile's `afterAttribute` value when set),
  * `computed` (the profile's computed `attribute` has the text value `value`, or at least
  * `minCount` when `value` is `""`), `product` (as `events`, counting only events whose product's
  * current `attribute`, `category`, `brand`, or `price_tier`, is `value`), `order_lines` (at least
  * `minCount` kept lines of the profile's orders whose purchase is in the window, of any product
  * when `attribute` is `""`, else of a product whose current `attribute` is `value`), `campaign`
  * (as `events`, counting only events whose campaign's current `attribute`, `campaign_id`,
  * `objective`, or `category`, is `value`), or `audience` (a member of `ref`); `negate` flips the
  * condition. See spec/cdp-bench/REFERENCE.md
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

/**
  * How complex generated audiences get: at most `conditions` conditions in one And group, at most
  * `groups` Or groups in one audience, and `anySource`, the share of events conditions with no
  * event source (each unions every behavior), and `refDepth`, the longest chain of references.
  * `name` is the preset the values came from. The `simple` values keep the five-shape cycle of
  * [[CdpAudienceRules.curated]]
  */
case class CdpSegmentComplexity(
    name: String,
    conditions: Int,
    groups: Int,
    anySource: Double,
    refDepth: Int
):
  def withName(n: String): CdpSegmentComplexity      = copy(name = n)
  def withConditions(n: Int): CdpSegmentComplexity   = copy(conditions = n)
  def withGroups(n: Int): CdpSegmentComplexity       = copy(groups = n)
  def withAnySource(s: Double): CdpSegmentComplexity = copy(anySource = s)
  def withRefDepth(n: Int): CdpSegmentComplexity     = copy(refDepth = n)

  /** Whether the values are the `simple` preset's, which curate the five-shape cycle */
  def isSimple: Boolean =
    val s = CdpSegmentComplexity.simple
    conditions == s.conditions && groups == s.groups && anySource == s.anySource &&
    refDepth == s.refDepth

  /** Refuse limits below one condition, group, or reference level, or a share outside [0, 1] */
  def validate(): Unit =
    if conditions < 1 || groups < 1 || refDepth < 1 || anySource < 0 || anySource > 1 then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"segment complexity ${this} needs at least 1 condition, group, and reference level " +
            "and a share in [0, 1]"
        )

end CdpSegmentComplexity

object CdpSegmentComplexity:
  /**
    * Today's generated audiences: at most 2 conditions and 2 groups, every event with a source, and
    * one level of references
    */
  val simple: CdpSegmentComplexity  = CdpSegmentComplexity("simple", 2, 2, 0, 1)
  val medium: CdpSegmentComplexity  = CdpSegmentComplexity("medium", 4, 3, 0.25, 2)
  val complex: CdpSegmentComplexity = CdpSegmentComplexity("complex", 8, 4, 0.5, 3)

  val presets: Seq[CdpSegmentComplexity] = Seq(simple, medium, complex)

  /** The preset `name`, with any of its values overridden */
  def of(
      name: String,
      conditions: Option[Int] = None,
      groups: Option[Int] = None,
      anySource: Option[Double] = None,
      refDepth: Option[Int] = None
  ): CdpSegmentComplexity =
    val p = presets
      .find(_.name == name)
      .getOrElse(
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"segment complexity ${name} isn't one of ${presets.map(_.name).mkString(", ")}"
          )
      )
    val c = CdpSegmentComplexity(
      name,
      conditions.getOrElse(p.conditions),
      groups.getOrElse(p.groups),
      anySource.getOrElse(p.anySource),
      refDepth.getOrElse(p.refDepth)
    )
    c.validate()
    c

end CdpSegmentComplexity

/**
  * The shape of one audience: its Or groups, conditions, reference conditions, events conditions
  * with no event source, and the length of strategy `B`'s query text for it
  */
case class CdpSegmentShape(
    audience: String,
    groups: Int,
    conditions: Int,
    references: Int,
    anySource: Int,
    queryChars: Int
)

object CdpAudienceRules:
  /** The event sources of the `cdp_event_sources` model; an events condition names one or `""` */
  val eventSources: Set[String] = Set("", "web", "app", "email", "orders")

  /** The identity key types an events condition may require of an event's key */
  val keyTypes: Set[String] = Set("", "customer_id", "anonymous_id")

  /** The profile attributes whose value time bounds an events condition (`<attribute>_sec`) */
  val timedAttributes: Set[String] = Set("", "email_opt_in")

  /** The product attributes an order-lines condition may test; `""` counts lines of any product */
  val lineAttributes: Set[String] = Set("", "category", "brand", "price_tier")

  /** The campaign attributes of the current metadata version a campaign condition may test */
  val campaignAttributes: Set[String] = Set("campaign_id", "objective", "category")

  /** The product attributes of the current catalog version a product condition may test */
  val productAttributes: Set[String] = Set("category", "brand", "price_tier")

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

  private def orderLines(
      a: String,
      grp: Int,
      cond: Int,
      attribute: String,
      value: String,
      windowSec: Long,
      minCount: Long
  ) = CdpAudienceRule(
    a,
    grp,
    cond,
    "order_lines",
    attribute = attribute,
    value = value,
    windowSec = windowSec,
    minCount = minCount
  )

  // A product, campaign, or order-lines condition: events or lines whose product's or campaign's
  // attribute is the value
  private def reference(
      kind: String,
      a: String,
      grp: Int,
      cond: Int,
      source: String,
      eventType: String,
      attribute: String,
      value: String,
      windowSec: Long,
      minCount: Long
  ) = CdpAudienceRule(
    a,
    grp,
    cond,
    kind,
    attribute = attribute,
    value = value,
    eventSource = source,
    eventType = eventType,
    windowSec = windowSec,
    minCount = minCount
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
    ref("cart_email", 1, 3, "unsubscribed").withNegate(true),
    // A kept line of a product currently in the category, at any time, so a return, a
    // cancellation, or a recategorization moves a member with no new event
    orderLines("category_buyers", 1, 1, "category", "apparel", 0, 1),
    // A view of a product of the brand, at any time
    reference("product", "brand_viewers", 1, 1, "", "product_view", "brand", "b065", 0, 1),
    // A click of a promo campaign in the window; a campaign whose metadata arrives after the click
    // moves the clicker with no new event
    reference(
      "campaign",
      "promo_clickers",
      1,
      1,
      "email",
      "email_click",
      "objective",
      "promo",
      windowSec,
      1
    )
  )

  /** The number of base audiences */
  val baseCount: Int = names(base(0)).size

  /** Audience names in rule order */
  def names(rules: Seq[CdpAudienceRule]): Seq[String] = rules.map(_.audience).distinct

  /**
    * Refuse rules the evaluation flow can't evaluate: an unknown kind or attribute (`computed`
    * names one of `computedAttributes`), a condition mixing kinds, a group without a positive
    * condition, a reference to an unknown audience, a cycle of references, or a chain of references
    * longer than `maxRefDepth`
    */
  def validate(
      rules: Seq[CdpAudienceRule],
      computedAttributes: Set[String] =
        CdpComputedAttributes.names(CdpComputedAttributes.base(0)).toSet,
      maxRefDepth: Int = 1
  ): Unit =
    def fail(msg: String): Nothing = throw StatusCode.INVALID_ARGUMENT.newException(msg)
    if rules.isEmpty then
      fail("no audience rules")
    val known = names(rules).toSet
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
        case "order_lines" if r.minCount < 1 || r.windowSec < 0 =>
          fail(s"audience ${r.audience} counts order lines with min_count < 1 or a negative window")
        case "order_lines"
            if !lineAttributes.contains(r.attribute) || r.attribute.isEmpty != r.value.isEmpty =>
          fail(s"audience ${r.audience} counts order lines by attribute ${r.attribute}=${r.value}")
        case "order_lines"
            if Seq(r.eventSource, r.eventType, r.keyType, r.afterAttribute, r.ref).exists(
              _.nonEmpty
            ) =>
          fail(s"audience ${r.audience} counts order lines with an events-only field")
        case "product"
            if r.minCount < 1 || r.windowSec < 0 || !eventSources.contains(r.eventSource) =>
          fail(s"audience ${r.audience} counts product events with a bad count, window, or source")
        case "product" if !productAttributes.contains(r.attribute) || r.value.isEmpty =>
          fail(s"audience ${r.audience} tests product attribute ${r.attribute}=${r.value}")
        case "campaign"
            if r.minCount < 1 || r.windowSec < 0 || !eventSources.contains(r.eventSource) =>
          fail(s"audience ${r.audience} counts campaign events with a bad count, window, or source")
        case "campaign" if !campaignAttributes.contains(r.attribute) || r.value.isEmpty =>
          fail(s"audience ${r.audience} tests campaign attribute ${r.attribute}=${r.value}")
        case "product" | "campaign" if Seq(r.keyType, r.afterAttribute, r.ref).exists(_.nonEmpty) =>
          fail(s"audience ${r.audience} counts ${r.kind} events with an events-only field")
        case "computed" if !computedAttributes.contains(r.attribute) =>
          fail(s"audience ${r.audience} tests unknown computed attribute ${r.attribute}")
        case "audience" if !known.contains(r.ref) =>
          fail(s"audience ${r.audience} references unknown audience ${r.ref}")
        case "attribute" | "events" | "computed" | "product" | "campaign" | "order_lines" |
            "audience" =>
        case other =>
          fail(s"audience ${r.audience} has unknown condition kind ${other}")
      end match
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
    val depths = refDepths(rules)
    depths
      .find(_._2 > maxRefDepth)
      .foreach((a, d) =>
        fail(s"audience ${a} has a chain of ${d} references, more than the run's ${maxRefDepth}")
      )

  end validate

  /**
    * The longest chain of references of each audience: 0 without references, else 1 + the largest
    * of its references'. Refuses a cycle of references
    */
  def refDepths(rules: Seq[CdpAudienceRule]): Map[String, Int] =
    val refs =
      rules
        .filter(_.kind == "audience")
        .groupMap(_.audience)(_.ref)
        .view
        .mapValues(_.distinct)
        .toMap
    val depth                                     = collection.mutable.Map.empty[String, Int]
    def visit(a: String, path: List[String]): Int = depth.getOrElse(
      a, {
        if path.contains(a) then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"audience references form a cycle: ${(a :: path).reverse.mkString(" -> ")}"
            )
        val d = refs.getOrElse(a, Nil).map(r => 1 + visit(r, a :: path)).maxOption.getOrElse(0)
        depth(a) = d
        d
      }
    )
    names(rules).map(a => a -> visit(a, Nil)).toMap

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

  // The candidate conditions of generated audiences: attribute values, event counts of one source,
  // event counts of any source, and counts of events or order lines by a product's or campaign's
  // attribute, by kind
  private case class Pools(
      attrConds: Seq[Cond],
      sourced: Seq[Cond],
      anySource: Seq[Cond],
      catalog: Seq[Seq[Cond]]
  )

  // The kinds that count events or order lines through the catalogs
  private val catalogKinds: Seq[String] = Seq("product", "campaign", "order_lines")

  // The share of wide audiences' conditions drawn from the catalog kinds
  private val catalogShare: Double = 0.25

  // What a counting condition counts: its events or its order lines. Conditions over one count
  // overlap whatever attribute they test, so a group never has two of them
  private def countFamily(
      kind: String,
      source: String,
      eventType: String,
      windowSec: Long
  ): String =
    if kind == "order_lines" then
      s"l:${windowSec}"
    else
      s"e:${source}/${eventType}/${windowSec}"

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
    * The base audiences plus `n - baseCount` generated ones, curated from candidate counts so their
    * sizes spread from about 0.1% to 30% of profiles. Generated audience `i` targets a share
    * log-spaced in [[minShare]]..[[maxShare]] and takes the unused definition of its family whose
    * estimated share is closest in log scale. Families cycle: one event count; an attribute and an
    * event count; an Or of two event counts; one attribute; a reference to an earlier generated
    * audience without an event count. Shares of compound audiences assume independent conditions,
    * so sizes are approximate. Under any other `complexity` than the `simple` values, audiences are
    * wider (see [[wide]]). The result depends only on the candidates and the complexity, so every
    * strategy and interval of a dataset gets the same rules
    */
  def curated(
      n: Int,
      windowSec: Long,
      candidates: Seq[CdpAudienceCandidate],
      complexity: CdpSegmentComplexity = CdpSegmentComplexity.simple
  ): Seq[CdpAudienceRule] =
    val baseRules = base(windowSec)
    if n < baseCount then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"a run needs at least the ${baseCount} base audiences, not ${n}")
    val m = n - baseCount
    if m == 0 then
      return baseRules
    val pool      = pools(candidates)
    val attrConds = pool.attrConds
    if !complexity.isSimple then
      val rules = baseRules ++ wide(m, pool, complexity)
      validate(rules, maxRefDepth = complexity.refDepth)
      return rules
    val eventConds = pool.sourced
    val used       = collection.mutable.Set.empty[String]
    val generated  = collection.mutable.ArrayBuffer.empty[(String, Pick)]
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
      val t      = targetShare(i, m)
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

  /**
    * The candidate conditions of generated audiences, each with its share of the population:
    * attribute values, event counts of one source, event counts of any source, and counts by a
    * product's or campaign's attribute. Refuses candidates without a population or event counts
    */
  private def pools(candidates: Seq[CdpAudienceCandidate]): Pools =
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
    def eventsOf(anySource: Boolean): Seq[Cond] = candidates
      .filter(c => c.kind == "events" && c.eventSource.isEmpty == anySource && usable(c))
      .sortBy(c => (c.eventSource, c.eventType, c.windowSec, c.minCount))
      .map(c =>
        Cond(
          (a, g, k) => events(a, g, k, c.eventSource, c.eventType, c.windowSec, c.minCount),
          share(c),
          s"e:${c.eventSource}/${c.eventType}/${c.windowSec}/${c.minCount}",
          countFamily(c.kind, c.eventSource, c.eventType, c.windowSec)
        )
      )
    val sourced = eventsOf(anySource = false)
    if sourced.isEmpty then
      throw StatusCode.INVALID_ARGUMENT.newException("no event counts to curate audiences from")
    def catalogOf(kind: String): Seq[Cond] = candidates
      .filter(c => c.kind == kind && usable(c))
      .sortBy(c => (c.attribute, c.value, c.eventSource, c.eventType, c.windowSec, c.minCount))
      .map { c =>
        val family = countFamily(c.kind, c.eventSource, c.eventType, c.windowSec)
        Cond(
          (a, g, k) =>
            reference(
              c.kind,
              a,
              g,
              k,
              c.eventSource,
              c.eventType,
              c.attribute,
              c.value,
              c.windowSec,
              c.minCount
            ),
          share(c),
          s"c:${c.kind}/${c.attribute}/${c.value}/${family}/${c.minCount}",
          family
        )
      }
    Pools(
      attrConds,
      sourced,
      eventsOf(anySource = true),
      catalogKinds.map(catalogOf).filter(_.nonEmpty)
    )

  end pools

  // The target share of generated audience `i` of `m`, log-spaced in minShare..maxShare
  private def targetShare(i: Int, m: Int): Double =
    if m == 1 then
      0.03
    else
      minShare * math.pow(maxShare / minShare, i.toDouble / (m - 1))

  private def distance(s: Double, t: Double): Double = math.abs(math.log(math.max(s, 1e-9) / t))

  /**
    * Generated audiences under a non-`simple` complexity. Audience `i` draws its number of groups
    * and of conditions per group from its own seeded stream, up to the complexity's limits, so its
    * shape doesn't depend on other audiences' draws. Its groups target shares that combine by Or to
    * its target, assuming independence; a group adds conditions greedily, each the one bringing the
    * group's estimated share closest to a target stepping geometrically down to the group's, never
    * two of one family. A quarter of the conditions count events or order lines through the
    * catalogs, each kind as often. An events condition has no source with probability `anySource`;
    * conditions after a group's first may be negated counts, and every fifth audience starts with a
    * reference to an earlier generated audience: one of the deepest whose chain the reference keeps
    * within `refDepth`, so chains reach the limit, then the closest in share
    */
  private def wide(m: Int, pool: Pools, complexity: CdpSegmentComplexity): Seq[CdpAudienceRule] =
    val out = collection.mutable.ArrayBuffer.empty[CdpAudienceRule]
    // Earlier generated audiences as (name, estimated share, longest chain of references)
    val referable = collection.mutable.ArrayBuffer.empty[(String, Double, Int)]
    for i <- 0 until m do
      val name = f"g${i + 1}%03d"
      // Hashed, since java.util.Random's first draws of adjacent seeds are correlated
      val rnd = scala.util.Random(scala.util.hashing.MurmurHash3.stringHash(s"segment:${name}"))
      val refFirst              = i % 5 == 4 && referable.exists(_._3 < complexity.refDepth)
      val (rules, share, depth) = wideAudience(
        name,
        targetShare(i, m),
        rnd,
        refFirst,
        referable.toSeq,
        pool,
        complexity
      )
      out ++= rules
      referable += ((name, share, depth))
    end for
    out.toSeq

  end wide

  /**
    * One audience in the shape [[wide]] describes, targeting `targetShare` of profiles: its rules,
    * its estimated share, and its longest chain of references. With `refFirst`, it starts with a
    * reference to one of `referable` (name, estimated share, longest chain)
    */
  private def wideAudience(
      name: String,
      targetShare: Double,
      rnd: scala.util.Random,
      refFirst: Boolean,
      referable: Seq[(String, Double, Int)],
      pool: Pools,
      complexity: CdpSegmentComplexity
  ): (Seq[CdpAudienceRule], Double, Int) =
    def negated(c: Cond): Cond = Cond(
      (a, g, k) => c.rows(a, g, k).withNegate(true),
      1 - c.share,
      s"!${c.key}",
      c.family
    )
    val attrConds = pool.attrConds
    val sourced   = pool.sourced
    val anySource = pool.anySource
    // The simple preset's rule streams keep their conditions
    val catalog =
      if complexity.isSimple then
        Nil
      else
        pool.catalog
    val out    = collection.mutable.ArrayBuffer.empty[CdpAudienceRule]
    val groups = 1 + rnd.nextInt(complexity.groups)
    val target = 1 - math.pow(1 - targetShare, 1.0 / groups)
    var depth  = 0
    var miss   = 1.0
    // Groups start from the same state, so a group never starts with an earlier group's first
    // condition, or two groups could be the same
    val firsts = collection.mutable.Set.empty[String]
    for g <- 1 to groups do
      val conds    = 1 + rnd.nextInt(complexity.conditions)
      val families = collection.mutable.Set.empty[String]
      var share    = 1.0
      var k        = 0
      while k < conds do
        val goal = math.pow(target, (k + 1).toDouble / conds)
        val any  = rnd.nextDouble() < complexity.anySource
        if g == 1 && k == 0 && refFirst then
          val deepest    = referable.map(_._3).filter(_ < complexity.refDepth).max
          val (r, s, rd) = referable.filter(_._3 == deepest).minBy((_, s, _) => distance(s, goal))
          out += ref(name, g, 1, r)
          share = s
          depth = rd + 1
          k += 1
        else
          val events =
            if any && anySource.nonEmpty then
              anySource
            else
              sourced
          def closest(attrs: Seq[Cond], counts: Seq[Cond]): Option[Cond] =
            val choices =
              if k == 0 then
                attrs ++ counts
              else
                attrs ++ counts ++ counts.map(negated)
            choices
              .filterNot(c => families.contains(c.family) || k == 0 && firsts.contains(c.key))
              .minByOption(c => distance(share * c.share, goal))
          val fromCatalog =
            if catalog.nonEmpty && rnd.nextDouble() < catalogShare then
              closest(Nil, catalog(rnd.nextInt(catalog.size)))
            else
              None
          fromCatalog.orElse(closest(attrConds, events)) match
            case Some(c) =>
              if k == 0 then
                firsts += c.key
              out += c.rows(name, g, k + 1)
              families += c.family
              share *= c.share
              k += 1
            case None =>
              k = conds
        end if
      end while
      miss *= 1 - share
    end for
    (out.toSeq, 1 - miss, depth)

  end wideAudience

  /**
    * The audiences of a rule-change stream ([[CdpRuleStream]]), curated from `candidates` under
    * `complexity` the way generated audiences are under a non-`simple` complexity
    */
  class StreamCurator(candidates: Seq[CdpAudienceCandidate], complexity: CdpSegmentComplexity):
    private val pool = pools(candidates)

    /**
      * A new audience `name` targeting `targetShare` of profiles, starting with a reference to one
      * of `referable` (name, estimated share, longest chain) when `refFirst`: its rules, estimated
      * share, and longest chain of references
      */
    def add(
        name: String,
        targetShare: Double,
        rnd: scala.util.Random,
        refFirst: Boolean,
        referable: Seq[(String, Double, Int)]
    ): (Seq[CdpAudienceRule], Double, Int) = wideAudience(
      name,
      targetShare,
      rnd,
      refFirst && referable.exists(_._3 < complexity.refDepth),
      referable,
      pool,
      complexity
    )

    /**
      * One edit of an audience's `rules`, as an agent tuning its size makes: an event count's
      * `min_count` up or down, an attribute condition's value, a condition added to a group below
      * the complexity's limit, or a condition removed from a group that keeps a positive one.
      * References are never added or removed. Returns `rules` when no edit applies
      */
    def edit(rules: Seq[CdpAudienceRule], rnd: scala.util.Random): Seq[CdpAudienceRule] =
      val name                               = rules.head.audience
      def family(r: CdpAudienceRule): String =
        r.kind match
          case "attribute" =>
            s"a:${r.attribute}"
          case k if k == "events" || catalogKinds.contains(k) =>
            countFamily(k, r.eventSource, r.eventType, r.windowSec)
          case _ =>
            s"r:${r.ref}"
      def replace(r: CdpAudienceRule, by: CdpAudienceRule): Seq[CdpAudienceRule] = rules.map(x =>
        if x == r then
          by
        else
          x
      )
      val groups                  = rules.groupBy(_.grp).toSeq.sortBy(_._1)
      def conds(g: Int): Seq[Int] = rules.filter(_.grp == g).map(_.cond).distinct
      val counts                  = rules
        .filter(r => r.kind == "events" || catalogKinds.contains(r.kind))
        .map { r => () =>
          val n =
            if r.minCount <= 1 || rnd.nextBoolean() then
              r.minCount + 1
            else
              r.minCount - 1
          replace(r, r.withMinCount(n))
        }
      val values = rules
        .filter(_.kind == "attribute")
        .flatMap { r =>
          val others = pool
            .attrConds
            .filter(c => c.family == family(r) && c.key != s"a:${r.attribute}=${r.value}")
          Option.when(others.nonEmpty) { () =>
            val c = others(rnd.nextInt(others.size))
            replace(r, c.rows(name, r.grp, r.cond).withNegate(r.negate))
          }
        }
      val adds = groups
        .filter((g, _) => conds(g).size < complexity.conditions)
        .flatMap { (g, rs) =>
          val used    = rs.map(family).toSet
          val choices = (pool.attrConds ++ pool.sourced).filterNot(c => used.contains(c.family))
          Option.when(choices.nonEmpty) { () =>
            val c       = choices(rnd.nextInt(choices.size))
            val negated = c.key.startsWith("e:") && rnd.nextDouble() < 0.3
            rules :+ c.rows(name, g, conds(g).max + 1).withNegate(negated)
          }
        }
      val removes = rules
        .filter(r =>
          r.kind != "audience" && conds(r.grp).size > 1 &&
            rules.exists(o => o.grp == r.grp && o.cond != r.cond && !o.negate)
        )
        .map(r => () => rules.filterNot(x => x.grp == r.grp && x.cond == r.cond))
      val ops = counts ++ values ++ adds ++ removes
      if ops.isEmpty then
        rules
      else
        ops(rnd.nextInt(ops.size))()

    end edit

  end StreamCurator

end CdpAudienceRules
