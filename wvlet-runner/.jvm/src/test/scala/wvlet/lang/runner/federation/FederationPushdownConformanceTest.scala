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

import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONBoolean
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.test.UniTest

import scala.io.Source
import scala.util.Using

/**
  * Loads the traces of the Lean model of the federated split (formal/, exported by `lake exe
  * federation-pushdown-traces`). Until the runner's `FederationPushdown` lands, this test checks
  * the fixture's shape: every scan names a table, every remote part reads only its own connector's
  * tables, and every row has one value per column. The pass's PR replaces these checks with a
  * replay of each plan.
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

  /** The tables a plan scans, and whether it has a remote part. */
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
              t.s("site")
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
      // Filter movement and the cut keep every scan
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

end FederationPushdownConformanceTest
