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
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.parser.WvletParser
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.EmptyRelationType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.model.RelationType
import wvlet.lang.model.expr.And
import wvlet.lang.model.expr.ContextInputRef
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.Identifier
import wvlet.lang.model.expr.InterpolatedString
import wvlet.lang.model.expr.JoinOn
import wvlet.lang.model.expr.SingleColumn
import wvlet.lang.model.expr.StringPart
import wvlet.lang.model.expr.UnquotedIdentifier
import wvlet.lang.model.expr.UnresolvedGroupingKey
import wvlet.lang.model.expr.UserFunctionCall
import wvlet.lang.model.expr.TrueLiteral
import wvlet.lang.model.plan.AliasedRelation
import wvlet.lang.model.plan.Filter
import wvlet.lang.model.plan.GroupBy
import wvlet.lang.model.plan.Join
import wvlet.lang.model.plan.JoinType
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.Project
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
  * federation-pushdown-traces`), checks the fixture's shape, and replays the model's filter
  * movement and cut of each statement against the runner's
  * [[wvlet.lang.runner.federation.FederationPushdown]] and
  * [[wvlet.lang.runner.federation.FederationSplit]].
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
    else if plan.contains("ship") then
      scans(obj(plan("input")))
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
    else if plan.contains("ship") then
      remotes(obj(plan("input")))
    else
      fail(s"Unknown plan node: ${plan.keys.mkString(", ")}")

  test("the fixture gives every table a site by how it is named") {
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
            case "source" | "engineLocal" | "values" =>
              engine
            case other =>
              fail(s"Unknown leaf kind: ${other}")
        t.s("site") shouldBe expected
        checkRows(t.list("rows"), t.list("columns").size)
      }
  }

  test("the fixture names a side, a kind, and rows for each join") {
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

  test("the fixture gives keys only to the aggregations that move") {
    val cases = fixture.list("aggregations").map(obj)
    cases.foreach { c =>
      List("left", "right", "none") shouldContain c.s("side")
      if c.s("side") == "none" then
        c.list("keys") shouldBe Nil
    }
  }

  test("the fixture cuts each statement into remote parts of one connector") {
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

  private def parseCond(text: String): Expression =
    var e: Option[Expression] = None
    WvletParser(CompilationUnit.fromWvletString(s"from t where ${text}"))
      .parse()
      .traverseOnce { case f: Filter =>
        e = Some(f.filterExpr)
      }
    e.getOrElse(fail(s"Not a condition: ${text}"))

  private def schemaOf(table: String): RelationType = SchemaType(
    None,
    Name.typeName(table),
    tables(table).list("columns").map(c => NamedType(Name.termName(str(c)), DataType.LongType))
  )

  // Fixture plans as runner plans: a scan the engine reads is `values`, conditions and conjuncts
  // are parsed expressions, and remote parts are placeholder scans
  private class Replay(engineAsTables: Boolean = false):
    private val names   = IdentityHashMap[LogicalPlan, String]()
    private val remotes = IdentityHashMap[LogicalPlan, (String, Relation)]()
    private val shipped = IdentityHashMap[LogicalPlan, (String, Relation)]()

    /** Engine tables read as table scans, which shipping can name */
    val engineTables = IdentityHashMap[LogicalPlan, Boolean]()

    /** Rows of `input` inlined for `site`, read back as the shipment */
    def ship(site: String, input: Relation): InlineRows =
      val rows = InlineRows("", FederationShipping.schemaOf(input), 0, Span.NoSpan)
      shipped.put(rows, (site, input))
      rows

    // By value: the cut copies the expressions of the nodes it rebuilds
    private val texts = scala.collection.mutable.Map.empty[Expression, String]

    def cond(text: String): Expression =
      val e = parseCond(text)
      texts(e) = text
      e

    def toPlan(plan: Map[String, JSONValue]): Relation =
      if plan.contains("scan") then
        val name = plan.s("scan")
        val t    = tables(name)
        val leaf =
          t.s("leaf") match
            case "engineLocal" | "values" if engineAsTables =>
              val t = TableScan(TableName(None, None, name), schemaOf(name), Nil, Span.NoSpan)
              engineTables.put(t, true)
              t
            case "engineLocal" | "values" =>
              Values(Nil, schemaOf(name), Span.NoSpan)
            case "unqualified" =>
              TableScan(TableName(None, None, name), schemaOf(name), Nil, Span.NoSpan)
            case _ =>
              TableScan(
                TableName(None, None, name),
                schemaOf(name),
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

    private def text(e: Expression): String = texts.getOrElse(
      e,
      fail(s"Unexpected expression: ${e}")
    )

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
          case a: AliasedRelation if shipped.containsKey(a.child) =>
            val (site, input) = shipped.get(a.child)
            Map("ship" -> site, "input" -> toJSON(input))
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

  private val sites = FederationSplit.Sites(
    leafSite = FederationSplit.leafSite(
      fixture.s("active"),
      c =>
        if tables.values.exists(t => t.s("leaf") == "source" && t.s("connector") == c) then
          engine
        else
          c
    ),
    portable = (_, _, _) => true
  )

  // The runner has no semi or anti join node: those are `exists` and `in` subqueries, whose
  // neighboring conjuncts already filter their left input
  private def runnerPlans = fixture
    .list("plans")
    .map(obj)
    .filterNot(p => hasSemiOrAnti(obj(p("plan"))))

  test("should move each conjunct over a join to the side the model does") {
    fixture
      .list("joins")
      .map(obj)
      .foreach { c =>
        val replay = Replay()
        val l      = replay.toPlan(Map("scan" -> JSONString("l")))
        val r      = replay.toPlan(Map("scan" -> JSONString("r")))
        val where  = replay.cond(c.s("where"))
        c.s("kind") match
          case kind @ ("inner" | "left") =>
            val join = Join(
              if kind == "inner" then
                JoinType.InnerJoin
              else
                JoinType.LeftOuterJoin
              ,
              l,
              r,
              JoinOn(replay.cond(c.s("on")), Span.NoSpan),
              asof = false,
              Span.NoSpan
            )
            val side =
              FederationPushdown.side(join, where) match
                case FederationPushdown.Side.Left =>
                  "left"
                case FederationPushdown.Side.Right =>
                  "right"
                case FederationPushdown.Side.Above =>
                  "above"
            side shouldBe c.s("side")
          case _ =>
            // A semi or anti join keeps the left input's columns only, so a conjunct over it
            // reads the left input: the runner's filter next to the subquery is already there
            c.s("side") shouldBe "left"
            FederationPushdown.side(
              Join(
                JoinType.InnerJoin,
                l,
                r,
                JoinOn(replay.cond(c.s("on")), Span.NoSpan),
                false,
                Span.NoSpan
              ),
              where
            ) shouldBe FederationPushdown.Side.Left
        end match
      }
  }

  test("should push each statement's filters as the model does") {
    val plans = runnerPlans
    plans.size shouldBe 10
    plans.foreach { p =>
      val replay = Replay()
      val pushed = FederationPushdown.pushFilters(replay.toPlan(obj(p("plan"))))
      replay.toJSON(pushed) shouldBe plain(p("pushed"))
    }
  }

  test("should cut each statement as the model does") {
    val plans = runnerPlans
    plans.size shouldBe 10
    plans.foreach { p =>
      val replay = Replay()
      val pushed = FederationPushdown.pushFilters(replay.toPlan(obj(p("plan"))))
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

  private def shipStatements = fixture
    .list("ships")
    .map(obj)
    .filterNot(p => hasSemiOrAnti(obj(p("plan"))))

  test("the fixture keeps every table of a statement through shipping and the cut") {
    val statements = fixture.list("ships").map(obj)
    statements.nonEmpty shouldBe true
    statements.foreach { p =>
      val plan = obj(p("plan"))
      remotes(obj(p("shipped"))) shouldBe Nil
      scans(obj(p("shipped"))).sorted shouldBe scans(plan).sorted
      scans(obj(p("cut"))).sorted shouldBe scans(plan).sorted
      checkRows(p.list("rows"), p.list("columns").size)
    }
  }

  test("should ship join inputs and cut each statement as the model does") {
    val shipRows    = fixture.list("shipRows").map(str).toSet
    val acceptLocal = fixture.list("acceptLocalRows").map(str).toSet
    val shipMaxRows = fixture("shipMaxRows").toJSON.toInt
    val boundary    = DataBoundary(
      (shipRows ++ acceptLocal)
        .toSeq
        .map(c =>
          ConnectorConfig(
            name = c,
            `type` = "trino",
            properties = Map(
              DataBoundary.ShipRows        -> shipRows.contains(c),
              DataBoundary.AcceptLocalRows -> acceptLocal.contains(c)
            )
          )
        )
    )
    val statements = shipStatements
    statements.size shouldBe 14
    statements.foreach { p =>
      val replay = Replay(engineAsTables = true)
      val sizes  = p.list("sizes").map(obj).map(s => plain(s("input")) -> s("rows").toJSON.toInt)
      val rules  = sites.copy(leafSite =
        r =>
          if replay.engineTables.containsKey(r) then
            engine
          else
            sites.leafSite(r)
      )
      // The runner's data boundary over the fixture's tables, by the owner of each one's rows
      def mayShip(site: String, input: Relation): Boolean =
        var ok = true
        input.traverse { case t: TableScan =>
          val table = tables(t.name.name)
          val owner =
            table.s("leaf") match
              case "values" =>
                DataBoundary.RowOwner.Query
              case "engineLocal" =>
                DataBoundary.RowOwner.Engine
              case "unqualified" =>
                DataBoundary.RowOwner.Connector(fixture.s("active"))
              case _ =>
                DataBoundary.RowOwner.Connector(table.s("connector"))
          ok &&= boundary.permits(owner, site)
        }
        ok
      val shipper = FederationShipping.Shipper(
        mayShip = mayShip(_, _),
        inline =
          (site, input) =>
            val rows = sizes
              .collectFirst {
                case (plan, n) if plan == replay.toJSON(input) =>
                  n
              }
              .getOrElse(fail(s"No size for ${replay.toJSON(input)} in ${p.s("name")}"))
            Option.when(rows <= shipMaxRows)(replay.ship(site, input))
      )
      val pushed = FederationPushdown.pushFilters(replay.toPlan(obj(p("plan"))))
      val result = FederationShipping.ship(pushed, rules, shipper)
      def check(what: String, actual: Any, expected: Any): Unit =
        if actual != expected then
          fail(s"${p.s("name")}: ${what}\n  runner: ${actual}\n  model:  ${expected}")
      check("shipped", replay.toJSON(result.plan), plain(p("shipped")))
      val cut = FederationSplit.cut(result.plan, result.sites)(replay.remote)
      check("cut", replay.toJSON(cut), plain(p("cut")))
    }
  }

  private def aggregateTemplate(text: String): Expression =
    val (column, fn)    = text.splitAt(text.lastIndexOf('.'))
    val arg: Expression =
      if column == "_" then
        ContextInputRef(DataType.LongType, Span.NoSpan)
      else
        UnquotedIdentifier(column, Span.NoSpan)
    val call =
      fn.drop(1) match
        case "count_distinct" =>
          "count(distinct "
        case other =>
          s"${other}("
    InterpolatedString(
      UnquotedIdentifier("sql", Span.NoSpan),
      List(StringPart(call, Span.NoSpan), arg, StringPart(")", Span.NoSpan)),
      DataType.LongType,
      isTripleQuote = false,
      Span.NoSpan
    )

  test("should aggregate the input the model does first, by its keys") {
    val cases = fixture.list("aggregations").map(obj)
    cases.size shouldBe 12
    val siteOf =
      (r: Relation) =>
        FederationSplit.label(r, sites) match
          case FederationSplit.Label.Site(s) if s != engine =>
            Some(s)
          case _ =>
            None
    cases.foreach { c =>
      val replay = Replay()
      val join   = replay.toPlan(
        Map(
          "join"  -> JSONString(c.s("kind")),
          "on"    -> JSONString(c.s("on")),
          "left"  -> JSONObject(Seq("scan" -> JSONString("l"))),
          "right" -> JSONObject(Seq("scan" -> JSONString("r")))
        )
      )
      val keys  = c.list("groupBy").map(str)
      val items =
        keys.map(k =>
          SingleColumn(
            UnquotedIdentifier(k, Span.NoSpan),
            UnquotedIdentifier(k, Span.NoSpan),
            Span.NoSpan
          )
        ) ++
          c.list("aggregates")
            .map(str)
            .zipWithIndex
            .map((a, i) =>
              SingleColumn(
                UnquotedIdentifier(s"x${i}", Span.NoSpan),
                aggregateTemplate(a),
                Span.NoSpan
              )
            )
      val grouped =
        if keys.isEmpty then
          join
        else
          GroupBy(
            join,
            keys.map(k =>
              UnresolvedGroupingKey(
                UnquotedIdentifier(k, Span.NoSpan),
                UnquotedIdentifier(k, Span.NoSpan),
                Span.NoSpan
              )
            ),
            Span.NoSpan
          )
      val decision = FederationAggregation.plan(Project(grouped, items, Span.NoSpan), siteOf)
      val side     =
        decision match
          case Some(e) if e.input eq join.asInstanceOf[Join].left =>
            "left"
          case Some(e) if e.input eq join.asInstanceOf[Join].right =>
            "right"
          case Some(e) =>
            fail(s"${c.s("name")}: aggregates an input that isn't the join's: ${e.input}")
          case None =>
            "none"
      (c.s("name"), side) shouldBe (c.s("name"), c.s("side"))
      decision.map(_.keys.sorted).getOrElse(Nil) shouldBe c.list("keys").map(str).sorted
      if side != "none" then
        plain(c("eager")) shouldBe plain(c("rows"))
    }
  }

  test("should keep a node calling a user-defined function out of remote parts") {
    // Cut.lean's engineOnly_filter: no SQL connector runs such a condition, however portable
    val replay = Replay()
    val l      = replay.toPlan(Map("scan" -> JSONString("l")))
    val call   = UserFunctionCall("f", Nil, DataType.BooleanType, Span.NoSpan)
    FederationSplit.label(Filter(l, TrueLiteral(Span.NoSpan), Span.NoSpan), sites) shouldBe
      FederationSplit.label(l, sites)
    FederationSplit.label(Filter(l, call, Span.NoSpan), sites) shouldBe FederationSplit.Label.Mixed
    FederationSplit.label(
      Filter(l, And(TrueLiteral(Span.NoSpan), call, Span.NoSpan), Span.NoSpan),
      sites
    ) shouldBe FederationSplit.Label.Mixed
  }

end FederationPushdownConformanceTest
