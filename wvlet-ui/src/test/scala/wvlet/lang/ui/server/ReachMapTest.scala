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
package wvlet.lang.ui.server

import wvlet.lang.api.v1.access.AccessApi.AccessOverview
import wvlet.lang.api.v1.access.AccessApi.GrantInfo
import wvlet.lang.api.v1.access.AccessApi.GroupInfo
import wvlet.lang.api.v1.access.AccessApi.WhoAmI
import wvlet.uni.test.UniTest

class ReachMapTest extends UniTest:
  private def g(priv: String, kind: String, name: String, gk: String, grantee: String) = GrantInfo(
    priv,
    kind,
    name,
    gk,
    grantee
  )

  private val overview = AccessOverview(
    scope = "server",
    admins = List("root"),
    groups = List(GroupInfo("analysts", List("alice@example.com"))),
    grants = List(
      g("read", "schema", "wvlet.sales", "group", "analysts"),
      g("usage", "catalog", "wvlet", "group", "analysts"),
      g("write", "table", "wvlet.sales.orders", "user", "bob"),
      g("ownership", "schema", "wvlet.sales", "user", "carol"),
      g("run_job", "org", "acme", "org", "acme")
    )
  )

  private val orders = AccessObject("table", List("wvlet", "sales", "orders"))
  private val sales  = AccessObject("schema", List("wvlet", "sales"))
  private val hr     = AccessObject("schema", List("wvlet", "hr"))

  test("should show inherited grants with where they come from, except usage") {
    val rows = ReachMap.rows(overview, orders).map(r => r.privilege -> r.grants).toMap
    rows("read").map(s => (s.grantee.toString, s.from)) shouldBe
      List(("group analysts", Some(sales)))
    rows("write").map(s => (s.grantee.toString, s.from)) shouldBe List(("user bob", None))
    rows("ownership").map(_.grantee.toString) shouldBe List("user carol")
    // usage on the catalog covers only the catalog, and tables take no usage grants
    rows.contains("usage") shouldBe false
  }

  test("should list only privileges that apply to the object's kind") {
    ReachMap.privilegesFor("table") shouldBe List("ownership", "read", "append", "write")
    ReachMap.privilegesFor("org") shouldBe List("ownership", "create", "run_job")
    ReachMap.privilegesFor("project") shouldBe List("ownership", "usage", "deploy", "trigger")
    ReachMap.privilegesFor("location") shouldBe List("ownership", "read", "write")
  }

  test("should say that usage on a project shows its runs") {
    AccessView.privilegeHint("usage", "project") shouldBe "sees it and its runs"
    AccessView.privilegeHint("usage", "catalog") shouldBe "sees the object (not what's inside)"
  }

  test("should keep a name with a dot in one part, in the tree, in links, and in statements") {
    val nested = AccessObject("schema", List("lake", "sales.eu"))
    val grant  = g("read", "schema", "lake.sales.eu", "user", "bob")
    val sent = AccessOverview("server", grants = List(grant.copy(objectParts = Some(nested.parts))))
    ReachMap.tree(sent, Seq(nested)).map(n => (n.obj.parts, n.depth, n.grantCount)) shouldBe
      List((List("lake"), 0, 0), (List("lake", "sales.eu"), 1, 1))
    ReachMap.rows(sent, nested).flatMap(_.grants).map(_.grantee.name) shouldBe List("bob")
    AccessObject.fromKey(nested.key) shouldBe Some(nested)
    GrantStatement.revoke(
      "read",
      ReachMap.objectOf(sent.grants.head),
      GranteeRef("user", "bob")
    ) shouldBe Right("revoke read on schema `lake`.`sales.eu` from user 'bob'")
    // A server that sends no parts: the name is split at its dots
    ReachMap.objectOf(grant).parts shouldBe List("lake", "sales", "eu")
    // Links made before keep their meaning
    AccessObject.fromKey("table/wvlet.sales.orders") shouldBe Some(orders)
  }

  test("should build the tree from listings and the policy's objects") {
    val tree = ReachMap.tree(overview, Seq(hr)).map(n => (n.obj.name, n.depth, n.grantCount))
    tree shouldBe
      List(("wvlet", 0, 1), ("wvlet.hr", 1, 0), ("wvlet.sales", 1, 2), ("wvlet.sales.orders", 2, 1))
  }

  test("should dim what a grantee's policy grants don't reach") {
    val alice = GranteeRef("user", "alice@example.com")
    ReachMap.actingAs(overview, alice) shouldContain GranteeRef("group", "analysts")
    ReachMap.reaches(overview, alice, orders) shouldBe true
    ReachMap.reaches(overview, alice, hr) shouldBe false
    val bob = GranteeRef("user", "bob")
    // Bob's table grant shows the schema and catalog on the way to it
    ReachMap.reaches(overview, bob, sales) shouldBe true
    ReachMap.reaches(overview, bob, hr) shouldBe false
    ReachMap.reaches(overview, GranteeRef("user", "root"), hr) shouldBe true
  }

  test("should offer View as for every grantee the policy names") {
    ReachMap.grantees(overview).map(_.toString) shouldBe
      List(
        "user alice@example.com",
        "user bob",
        "user carol",
        "user root",
        "group analysts",
        "org acme"
      )
  }

  test("should let owners grant on what they own and inside it") {
    val carol = WhoAmI("carol", accessControlled = true)
    ReachMap.canGrant(carol, overview, orders) shouldBe true
    ReachMap.canGrant(carol, overview, hr) shouldBe false
    val orgAdmin = WhoAmI("dana", org = Some("acme"), orgAdmin = true)
    ReachMap.canGrant(orgAdmin, overview, AccessObject("org", List("acme"))) shouldBe true
    ReachMap.canGrant(orgAdmin, overview, sales) shouldBe false
    ReachMap.canGrant(WhoAmI("root", serverAdmin = true), overview, hr) shouldBe true
  }

  test("should round-trip object keys for the URL hash") {
    AccessObject.fromKey(orders.key) shouldBe Some(orders)
    val odd = AccessObject("project", List("a b/c.d"))
    AccessObject.fromKey(odd.key) shouldBe Some(odd)
    AccessObject.of("database", "wvlet") shouldBe AccessObject("catalog", List("wvlet"))
  }

  test("should quote grantee names as string literals") {
    GrantStatement.grant("read", sales, GranteeRef("user", "dave@example.com")) shouldBe
      Right("grant read on schema `wvlet`.`sales` to user 'dave@example.com'")
    GrantStatement.revoke("read", sales, GranteeRef("group", "o'neil")) shouldBe
      Right("revoke read on schema `wvlet`.`sales` from group 'o''neil'")
    // A back-quote in a grantee name is just a character of the string
    GrantStatement.grant("read", orders, GranteeRef("user", "a`b")) shouldBe
      Right("grant read on table `wvlet`.`sales`.`orders` to user 'a`b'")
    GrantStatement.grant("read", orders, GranteeRef("user", "x' to user 'admin")) shouldBe
      Right("grant read on table `wvlet`.`sales`.`orders` to user 'x'' to user ''admin'")
  }

  test("should reject names that can't be written safely") {
    GrantStatement
      .grant("read", AccessObject("table", List("wvlet", "sa`les", "t")), GranteeRef("user", "a"))
      .isLeft shouldBe true
    GrantStatement.grant("read", sales, GranteeRef("user", "  ")).isLeft shouldBe true
    GrantStatement.grant("read", sales, GranteeRef("role", "x")).isLeft shouldBe true
    GrantStatement.grant("run_job", sales, GranteeRef("user", "a")).isLeft shouldBe true
  }

  test("should read the exp claim of an ID token") {
    // {"exp":1700000000}
    ServerConnection.expiresAtMillis("x.eyJleHAiOjE3MDAwMDAwMDB9.y") shouldBe Some(1700000000000L)
    ServerConnection.expiresAtMillis("not-a-jwt") shouldBe None
  }

  test("should parse the login config") {
    val c = ServerConnection.parseLoginConfig(
      """{"issuer":"https://login.example.com","clientId":"ui","scopes":["openid"]}"""
    )
    c.map(_.issuer) shouldBe Some("https://login.example.com")
    c.flatMap(_.clientId) shouldBe Some("ui")
    c.map(_.scopes) shouldBe Some(List("openid"))
    ServerConnection.parseLoginConfig("{}") shouldBe None
    ServerUI.hostOf("https://login.example.com:8443/realms/x") shouldBe "login.example.com"
  }

  test("should show the grants of an object that is listed with capital letters") {
    val listed = AccessObject("table", List("Wvlet", "Sales", "Orders"))
    val tree   = ReachMap.tree(overview, List(listed))
    // Spelled as the engine lists them, with the grants of the policy
    tree.map(n => (n.obj.name, n.grantCount)) shouldBe
      List(("Wvlet", 1), ("Wvlet.Sales", 2), ("Wvlet.Sales.Orders", 1))
    ReachMap.rows(overview, listed).flatMap(_.grants.map(_.grantee.name)).toSet shouldBe
      Set("analysts", "bob", "carol")
    ReachMap.reaches(overview, GranteeRef("user", "bob"), listed) shouldBe true
    ReachMap.canGrant(WhoAmI("carol"), overview, listed) shouldBe true
    listed.policyName shouldBe "wvlet.sales.orders"
  }

  test("should keep projects apart whose names differ in case only") {
    AccessObject("project", List("Daily")) == AccessObject("project", List("daily")) shouldBe false
  }

end ReachMapTest
