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
package wvlet.lang.compiler.parser

import wvlet.lang.access.Grantee
import wvlet.lang.access.Privilege
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.codegen.WvletGenerator
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

/** `grant`, `revoke`, and `show grants` in Wvlet and SQL */
class GrantStatementParserTest extends UniTest:
  private def statements(plan: LogicalPlan): List[LogicalPlan] =
    plan match
      case p: PackageDef =>
        p.statements
      case other =>
        List(other)

  private def wv(s: String): LogicalPlan =
    statements(WvletParser(CompilationUnit.fromWvletString(s)).parse()).head

  private def sql(s: String): LogicalPlan =
    statements(SqlParser(CompilationUnit.fromSqlString(s)).parse()).head

  test("should parse grant with several privileges in Wvlet") {
    wv("grant read, append on schema sales.analytics to group analysts") shouldMatch {
      case g: GrantPrivileges =>
        g.privileges shouldBe List(Privilege.read, Privilege.append)
        g.objectKind shouldBe "schema"
        g.objectName.fullName shouldBe "sales.analytics"
        g.grantee shouldBe Grantee.Group("analysts")
    }
  }

  test("should parse grants on orgs and projects") {
    wv("grant run_job on org acme to org acme") shouldMatch { case g: GrantPrivileges =>
      g.privileges shouldBe List(Privilege.run_job)
      g.objectKind shouldBe "org"
      g.objectName.fullName shouldBe "acme"
    }
    wv("grant deploy, trigger on project finance_etl to user 'ci-finance'") shouldMatch {
      case g: GrantPrivileges =>
        g.privileges shouldBe List(Privilege.deploy, Privilege.trigger)
        g.objectKind shouldBe "project"
        g.grantee shouldBe Grantee.User("ci-finance")
    }
  }

  test("should end a query at a grant or revoke on the next line") {
    val plan = WvletParser(
      CompilationUnit.fromWvletString(
        "show grants to group analysts\ngrant run_job on org acme to org acme\nfrom t\nrevoke read on table t from user a"
      )
    ).parse()
    statements(plan).map(_.getClass.getSimpleName) shouldBe
      List("Query", "GrantPrivileges", "Query", "RevokePrivileges")
  }

  test("should read database as catalog and quoted grantee names") {
    wv("revoke usage on database sales from user 'alice@example.com'") shouldMatch {
      case r: RevokePrivileges =>
        r.objectKind shouldBe "catalog"
        r.grantee shouldBe Grantee.User("alice@example.com")
    }
    wv("grant all privileges on connection td to org acme") shouldMatch { case g: GrantPrivileges =>
      g.privileges shouldBe List(Privilege.ownership)
      g.grantee shouldBe Grantee.Org("acme")
    }
  }

  test("should reject unknown privileges, objects, and grantees") {
    def syntaxError(s: String): Unit =
      intercept[WvletLangException](wv(s)).statusCode shouldBe StatusCode.SYNTAX_ERROR
    syntaxError("grant fly on table t to user a")
    syntaxError("grant read on view v to user a")
    syntaxError("grant read on table t to role r")
  }

  test("should parse show grants on an object and to a grantee in Wvlet") {
    wv("show grants on table sales.analytics.daily") shouldMatch { case Query(s: ShowGrants, _) =>
      s.objectKind shouldBe Some("table")
      s.objectName.fullName shouldBe "sales.analytics.daily"
    }
    wv("show grants to group analysts") shouldMatch { case Query(s: ShowGrants, _) =>
      s.grantee shouldBe Some(Grantee.Group("analysts"))
    }
    wv("show grants") shouldMatch { case Query(s: ShowGrants, _) =>
      s.objectKind shouldBe None
      s.grantee shouldBe None
    }
  }

  test("should parse GRANT and REVOKE in SQL with Trino's defaults") {
    sql("GRANT SELECT, INSERT ON orders TO alice") shouldMatch { case g: GrantPrivileges =>
      g.privileges shouldBe List(Privilege.read, Privilege.append)
      g.objectKind shouldBe "table"
      g.objectName.fullName shouldBe "orders"
      g.grantee shouldBe Grantee.User("alice")
    }
    sql("REVOKE USAGE ON SCHEMA sales.raw FROM GROUP ops") shouldMatch { case r: RevokePrivileges =>
      r.objectKind shouldBe "schema"
      r.grantee shouldBe Grantee.Group("ops")
    }
    // A table named like an object kind
    sql("GRANT SELECT ON schema TO bob") shouldMatch { case g: GrantPrivileges =>
      g.objectKind shouldBe "table"
      g.objectName.fullName shouldBe "schema"
    }
  }

  test("should keep SHOW GRANTS ON TABLE as a pass-through show in SQL") {
    sql("SHOW GRANTS ON TABLE s1.t") shouldMatch { case s: Show =>
      s.showType shouldBe ShowType.grants
    }
    sql("SHOW GRANTS ON CATALOG sales") shouldMatch { case s: ShowGrants =>
      s.objectKind shouldBe Some("catalog")
    }
    sql("SHOW GRANTS TO GROUP analysts") shouldMatch { case s: ShowGrants =>
      s.grantee shouldBe Some(Grantee.Group("analysts"))
    }
  }

  test("should print grant statements back as Wvlet") {
    val text = "grant read, write on schema sales.analytics to user 'alice@example.com'"
    WvletGenerator().print(wv(text)) shouldContain text
    WvletGenerator().print(sql("REVOKE SELECT ON t FROM bob")) shouldContain
      "revoke read on table t from user bob"
    val quoted = WvletGenerator().print(sql("GRANT SELECT ON t TO USER 'o''brien@x.com'"))
    wv(quoted) shouldMatch { case g: GrantPrivileges =>
      g.grantee shouldBe Grantee.User("o'brien@x.com")
    }
    WvletGenerator().print(sql("SHOW GRANTS ON TABLE t")) shouldContain "show grants on table t"
    WvletGenerator().print(sql("REVOKE SELECT ON t FROM \"from\"")) shouldContain "from user 'from'"
  }

end GrantStatementParserTest
