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
package wvlet.lang.runner.federation

import wvlet.lang.api.Span
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.model.DataType.EmptyRelationType
import wvlet.lang.model.expr.And
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.Identifier
import wvlet.lang.model.expr.JoinOn
import wvlet.lang.model.expr.UnquotedIdentifier
import wvlet.lang.model.plan.Filter
import wvlet.lang.model.plan.Join
import wvlet.lang.model.plan.JoinType
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.Relation
import wvlet.lang.model.plan.TableScan
import wvlet.lang.model.plan.Values
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONBoolean
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.test.UniTest

import java.util.IdentityHashMap
import scala.io.Source
import scala.util.Using

/**
  * Loads the traces of the Lean model of the federated split (formal/, exported by `lake exe
  * federation-pushdown-traces`), checks the fixture's shape, and replays the model's cut of each
  * statement against the runner's [[wvlet.lang.runner.federation.FederationSplit]]. Filter movement
  * comes with the runner's pushdown, so the replay cuts the model's pushed plan.
  */
class FederationPushdownConformanceTest extends UniTest:

  private val fixture: Map[String, JSONValue] =
    val text =
      Using.resource(
        Source.fromInputStream(
          getClass.getResourceAsStream(
            "/wvlet/lang/runner/federation/federation-pushdown-traces.json"
          )
        )
      )(_.mkString)
    obj(JSON.parse(text))

  private def obj(v: JSONValue): Map[String, JSONValue] =
    v match
      case JSONObject(entries) =>
        entries.toMap
      case other =>
        fail(s"Expected a JSON object: ${other.toJSON}")

  private def arr(v: JSONValue): List[JSONValue] =
    v match
      case JSONArray(elems) =>
        elems.toList
      case other =>
        fail(s"Expected a JSON array: ${other.toJSON}")

  private def str(v: JSONValue): String =
    v match
      case JSONString(s) =>
        s
      case other =>
        fail(s"Expected a string: ${other.toJSON}")

  extension (m: Map[String, JSONValue])
    private def s(key: String): String             = str(m(key))
    private def list(key: String): List[JSONValue] = arr(m(key))

  private val engine = "engine"

  private val tables: Map[String, Map[String, JSONValue]] =
    fixture.list("tables").map(obj).map(t => t.s("name") -> t).toMap

  private def siteOf(table: String): String = tables(table).s("site")

  private def checkRows(rows: List[JSONValue], width: Int): Unit = rows.foreach { r =>
    arr(r).size shouldBe width
  }

  private def scans(plan: Map[String, JSONValue]): List[String] =
    if plan.contains("scan") then
      List(plan.s("scan"))
    else if plan.contains("filter") then
      scans(obj(plan("input")))
    else if plan.contains("join") then
      scans(obj(plan("left"))) ++ scans(obj(plan("right")))
    else if plan.contains("remote") then
      scans(obj(plan("fragment")))
    else
      fail(s"Unknown plan node: ${plan.keys.mkString(", ")}")

  private def remotes(plan: Map[String, JSONValue]): List[(String, Map[String, JSONValue])] =
    if plan.contains("scan") then
      Nil
    else if plan.contains("filter") then
      remotes(obj(plan("input")))
    else if plan.contains("join") then
      remotes(obj(plan("left"))) ++ remotes(obj(plan("right")))
    else if plan.contains("remote") then
      List(plan.s("remote") -> obj(plan("fragment")))
    else
      fail(s"Unknown plan node: ${plan.keys.mkString(", ")}")

  test("should give every table a site by how it is named") {
    val active = fixture.s("active")
    tables
      .values
      .foreach { t =>
        val expected =
          t.s("leaf") match
            case "connector" =>
              t.s("connector")
            case "unqualified" =>
              active
            case "source" | "engineLocal" =>
              engine
            case other =>
              fail(s"Unknown leaf kind: ${other}")
        t.s("site") shouldBe expected
        checkRows(t.list("rows"), t.list("columns").size)
      }
  }

  test("should move a conjunct over a join only to an input it may filter") {
    val cases = fixture.list("joins").map(obj)
    cases.nonEmpty shouldBe true
    cases.foreach { c =>
      val kind = c.s("kind")
      val side = c.s("side")
      List("inner", "left", "semi", "anti") shouldContain kind
      List("left", "right", "above") shouldContain side
      if side == "right" then
        kind shouldBe "inner"
      c("trueConstant") match
        case JSONBoolean(_) =>
        case other          =>
          fail(s"Expected a boolean: ${other.toJSON}")
      val width =
        kind match
          case "semi" | "anti" =>
            2
          case _ =>
            4
      checkRows(c.list("rows"), width)
    }
  }

  test("should cut each statement into single-connector remote parts") {
    val plans = fixture.list("plans").map(obj)
    plans.nonEmpty shouldBe true
    plans.foreach { p =>
      val plan = obj(p("plan"))
      val cut  = obj(p("cut"))
      remotes(plan) shouldBe Nil
      remotes(obj(p("pushed"))) shouldBe Nil
      scans(obj(p("pushed"))).sorted shouldBe scans(plan).sorted
      scans(cut).sorted shouldBe scans(plan).sorted
      scans(plan).foreach(t => tables.contains(t) shouldBe true)
      remotes(cut).foreach { (site, fragment) =>
        site shouldNotBe engine
        scans(fragment).foreach(t => siteOf(t) shouldBe site)
      }
      p.s("label") match
        case "mixed" =>
          cut.contains("remote") shouldBe false
        case `engine` =>
          remotes(cut) shouldBe Nil
        case site =>
          cut.s("remote") shouldBe site
      checkRows(p.list("rows"), p.list("columns").size)
    }
  }

  // Fixture plans as runner plans: a scan of an engine table is `values`, conditions and conjuncts
  // are identifiers holding their text, and remote parts are placeholder scans
  private class Replay:
    private val names   = IdentityHashMap[LogicalPlan, String]()
    private val remotes = IdentityHashMap[LogicalPlan, (String, Relation)]()

    private def cond(text: String): Expression = UnquotedIdentifier(text, Span.NoSpan)

    def toPlan(plan: Map[String, JSONValue]): Relation =
      if plan.contains("scan") then
        val name = plan.s("scan")
        val t    = tables(name)
        val leaf =
          t.s("leaf") match
            case "engineLocal" =>
              Values(Nil, EmptyRelationType, Span.NoSpan)
            case "unqualified" =>
              TableScan(TableName(None, None, name), EmptyRelationType, Nil, Span.NoSpan)
            case _ =>
              TableScan(
                TableName(None, None, name),
                EmptyRelationType,
                Nil,
                Span.NoSpan,
                connectorName = Some(t.s("connector"))
              )
        names.put(leaf, name)
        leaf
      else if plan.contains("filter") then
        val ps = plan.list("filter").map(p => cond(str(p)))
        Filter(toPlan(obj(plan("input"))), ps.reduceLeft(And(_, _, Span.NoSpan)), Span.NoSpan)
      else if plan.contains("join") then
        val kind =
          plan.s("join") match
            case "inner" =>
              JoinType.InnerJoin
            case "left" =>
              JoinType.LeftOuterJoin
            case "right" =>
              JoinType.RightOuterJoin
            case "full" =>
              JoinType.FullOuterJoin
            case other =>
              fail(s"No runner join for ${other}")
        Join(
          kind,
          toPlan(obj(plan("left"))),
          toPlan(obj(plan("right"))),
          JoinOn(cond(plan.s("on")), Span.NoSpan),
          asof = false,
          Span.NoSpan
        )
      else
        fail(s"Unexpected plan node: ${plan.keys.mkString(", ")}")

    def remote(site: String, fragment: Relation): Relation =
      val placeholder = Values(Nil, EmptyRelationType, Span.NoSpan)
      remotes.put(placeholder, (site, fragment))
      placeholder

    private def text(e: Expression): String =
      e match
        case i: Identifier =>
          i.unquotedValue
        case other =>
          fail(s"Unexpected expression: ${other}")

    def toJSON(p: LogicalPlan): Any =
      if remotes.containsKey(p) then
        val (site, fragment) = remotes.get(p)
        Map("remote" -> site, "fragment" -> toJSON(fragment))
      else
        p match
          case f: Filter =>
            Map(
              "filter" -> FederationSplit.conjuncts(f.filterExpr).map(text),
              "input"  -> toJSON(f.child)
            )
          case j: Join =>
            val kind =
              j.joinType match
                case JoinType.InnerJoin =>
                  "inner"
                case JoinType.LeftOuterJoin =>
                  "left"
                case JoinType.RightOuterJoin =>
                  "right"
                case JoinType.FullOuterJoin =>
                  "full"
                case other =>
                  fail(s"Unexpected join: ${other}")
            val on =
              j.cond match
                case JoinOn(e, _) =>
                  text(e)
                case other =>
                  fail(s"Unexpected join condition: ${other}")
            Map("join" -> kind, "on" -> on, "left" -> toJSON(j.left), "right" -> toJSON(j.right))
          case leaf if names.containsKey(leaf) =>
            Map("scan" -> names.get(leaf))
          case other =>
            fail(s"Unexpected plan: ${other}")

  end Replay

  private def plain(v: JSONValue): Any =
    v match
      case JSONObject(entries) =>
        entries.map((k, x) => k -> plain(x)).toMap
      case JSONArray(elems) =>
        elems.map(plain).toList
      case JSONString(s) =>
        s
      case other =>
        other.toJSON

  private def hasSemiOrAnti(plan: Map[String, JSONValue]): Boolean =
    if plan.contains("filter") then
      hasSemiOrAnti(obj(plan("input")))
    else if plan.contains("join") then
      List("semi", "anti").contains(plan.s("join")) || hasSemiOrAnti(obj(plan("left"))) ||
      hasSemiOrAnti(obj(plan("right")))
    else
      false

  test("should cut each statement as the model does") {
    val sourceConnectors = tables.values.filter(_.s("leaf") == "source").map(_.s("connector")).toSet
    val sites            = FederationSplit.Sites(
      leafSite = FederationSplit.leafSite(
        fixture.s("active"),
        c =>
          if sourceConnectors.contains(c) then
            engine
          else
            c
      ),
      // The fixture's conditions are all portable
      portable = (_, _) => true
    )
    // The runner has no semi or anti join node: those are `exists` and `in` subqueries, which
    // stay on the engine until the runner's pushdown moves them
    val plans = fixture.list("plans").map(obj).filterNot(p => hasSemiOrAnti(obj(p("pushed"))))
    plans.size shouldBe 10
    plans.foreach { p =>
      val replay = Replay()
      val pushed = replay.toPlan(obj(p("pushed")))
      val label  =
        FederationSplit.label(pushed, sites) match
          case FederationSplit.Label.Site(s) =>
            s
          case FederationSplit.Label.Mixed =>
            "mixed"
      label shouldBe p.s("label")
      val cut = FederationSplit.cut(pushed, sites)(replay.remote)
      replay.toJSON(cut) shouldBe plain(p("cut"))
    }
  }

end FederationPushdownConformanceTest
