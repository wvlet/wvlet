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
  * One row of the `computed_attribute_defs` table: a per-profile value computed by `function` over
  * the profile events of `eventSource` and `eventType` (`""` for any) in the last `windowSec`
  * seconds, or ever when 0. `function` is `count`, `sum` (of `amount`, in cents), `first_time`,
  * `last_time`, `most_frequent`, or `distinct_count`; the last two read `field`. See
  * spec/cdp-bench/README.md
  */
case class CdpAttributeDef(
    attribute: String,
    function: String,
    eventSource: String = "",
    eventType: String = "",
    field: String = "",
    windowSec: Long = 0
):
  def withAttribute(a: String): CdpAttributeDef   = copy(attribute = a)
  def withFunction(f: String): CdpAttributeDef    = copy(function = f)
  def withEventSource(s: String): CdpAttributeDef = copy(eventSource = s)
  def withEventType(t: String): CdpAttributeDef   = copy(eventType = t)
  def withField(f: String): CdpAttributeDef       = copy(field = f)
  def withWindowSec(sec: Long): CdpAttributeDef   = copy(windowSec = sec)

object CdpComputedAttributes:
  /** Functions over the matching events and the field each one reads (`""`: none) */
  val functions: Map[String, Set[String]] = Map(
    "count"          -> Set(""),
    "first_time"     -> Set(""),
    "last_time"      -> Set(""),
    "sum"            -> Set("amount"),
    "distinct_count" -> Set("product_id", "event_type", "currency"),
    "most_frequent"  -> Set("product_id", "event_type", "currency")
  )

  /**
    * The attributes every run has, one per function: all-time ones, which L1 maintains from
    * partials, and windowed ones over the run's window, which L1 recomputes as the window slides
    */
  def base(windowSec: Long): Seq[CdpAttributeDef] = Seq(
    CdpAttributeDef("orders_ever", "count", eventSource = "orders"),
    CdpAttributeDef("spend_ever", "sum", eventSource = "orders", field = "amount"),
    CdpAttributeDef("first_seen", "first_time"),
    CdpAttributeDef("last_seen", "last_time"),
    CdpAttributeDef("products_ever", "distinct_count", field = "product_id"),
    CdpAttributeDef("carts_window", "count", eventType = "add_to_cart", windowSec = windowSec),
    CdpAttributeDef("top_product", "most_frequent", field = "product_id", windowSec = windowSec)
  )

  /** Attribute names in definition order */
  def names(defs: Seq[CdpAttributeDef]): Seq[String] = defs.map(_.attribute)

  /**
    * Refuse definitions the flows can't compute: a duplicate name, or an unknown function or field
    */
  def validate(defs: Seq[CdpAttributeDef]): Unit =
    def fail(msg: String): Nothing = throw StatusCode.INVALID_ARGUMENT.newException(msg)
    if names(defs).distinct.size != defs.size then
      fail(s"computed attributes repeat a name: ${names(defs).mkString(", ")}")
    defs.foreach { d =>
      if Seq(d.attribute, d.eventSource, d.eventType).exists(_.contains("'")) then
        fail(s"computed attribute ${d} contains a quote")
      if !CdpAudienceRules.eventSources.contains(d.eventSource) then
        fail(s"computed attribute ${d.attribute} reads unknown event source ${d.eventSource}")
      if d.windowSec < 0 then
        fail(s"computed attribute ${d.attribute} has a negative window")
      functions.get(d.function) match
        case None =>
          fail(s"computed attribute ${d.attribute} has unknown function ${d.function}")
        case Some(fields) if !fields.contains(d.field) =>
          fail(s"computed attribute ${d.attribute}: ${d.function} can't read field ${d.field}")
        case _ =>
    }

  /** A Wvlet statement that saves the definitions to `cdp.main.computed_attribute_defs` */
  def saveStatement(defs: Seq[CdpAttributeDef]): String =
    def q(s: String): String = s"'${s}'"
    val rows                 = defs.map(d =>
      Seq(
        q(d.attribute),
        q(d.function),
        q(d.eventSource),
        q(d.eventType),
        q(d.field),
        d.windowSec.toString
      ).mkString("[", ", ", "]")
    )
    s"""from [
       |  ${rows.mkString(",\n  ")}
       |] as t(attribute, function, event_source, event_type, field, window_sec)
       |save to cdp.main.computed_attribute_defs""".stripMargin

end CdpComputedAttributes
