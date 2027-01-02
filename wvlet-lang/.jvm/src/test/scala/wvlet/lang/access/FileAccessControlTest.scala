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
package wvlet.lang.access

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path

class FileAccessControlTest extends UniTest:
  private def withPolicyFile(content: String)(body: Path => Unit): Unit =
    val dir  = Files.createTempDirectory("wvlet-access")
    val file = dir.resolve("access.json")
    Files.writeString(file, content)
    try
      body(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)

  private val alice = Principal("alice")
  private val sales = SecurableObject.schema("sales", "analytics")

  private val policyText =
    """{
      |  // Server admins pass every check
      |  "admins": ["root@example.com"],
      |  "groups": {"analysts": ["alice"]},
      |  "grants": [
      |    {"privilege": "read", "on": "schema sales.analytics", "to": "group analysts"},
      |    {"privilege": "usage", "on": "database sales", "to": "org acme"},
      |  ]
      |}""".stripMargin

  test("should read grants, groups, and admins from a JSONC file") {
    withPolicyFile(policyText) { file =>
      val ac = FileAccessControl(file.toString)
      ac.check(alice, sales, Privilege.read) shouldBe true
      ac.check(alice, sales, Privilege.write) shouldBe false
      ac.isAdmin(Principal("root@example.com")) shouldBe true
      ac.check(
        Principal("bob").withOrg("acme"),
        SecurableObject.catalog("sales"),
        Privilege.usage
      ) shouldBe true
    }
  }

  test("should read org admins and keep them when grants rewrite the file") {
    withPolicyFile("""{"orgAdmins": {"acme": ["carol"]}, "grants": []}""") { file =>
      val ac    = FileAccessControl(file.toString)
      val carol = Principal("carol").withOrg("acme")
      ac.isOrgAdmin(carol) shouldBe true
      ac.isOrgAdmin(Principal("carol").withOrg("globex")) shouldBe false
      ac.isOrgAdmin(Principal("carol")) shouldBe false
      ac.isAdmin(carol) shouldBe false
      ac.grant(Grant(Privilege.read, sales, Grantee.User("alice")))
      FileAccessControl(file.toString).isOrgAdmin(carol) shouldBe true
    }
  }

  test("should fail closed on a missing or invalid file") {
    intercept[WvletLangException](FileAccessControl("target/no-such-access.json"))
      .statusCode shouldBe StatusCode.FILE_NOT_FOUND
    withPolicyFile("""{"grants": [{"privilege": "fly", "on": "catalog x", "to": "user a"}]}""") {
      file =>
        intercept[WvletLangException](FileAccessControl(file.toString)).statusCode shouldBe
          StatusCode.INVALID_ARGUMENT
    }
  }

  test("should apply an edit of the file, and keep the last good policy when it is invalid") {
    withPolicyFile(policyText) { file =>
      val ac                                      = FileAccessControl(file.toString)
      def edit(text: String, laterMs: Long): Unit =
        Files.writeString(file, text)
        Files.setLastModifiedTime(
          file,
          java.nio.file.attribute.FileTime.fromMillis(System.currentTimeMillis() + laterMs)
        )
        ac.refresh()
      edit("""{"grants": []}""", 5000)
      ac.check(alice, sales, Privilege.read) shouldBe false
      edit(policyText, 10000)
      ac.check(alice, sales, Privilege.read) shouldBe true
      edit("{ not json", 15000)
      ac.check(alice, sales, Privilege.read) shouldBe true
    }
  }

  test("should read back every grant that it writes, also on names with dots") {
    withPolicyFile(policyText) { file =>
      val ac     = FileAccessControl(file.toString)
      val before = ac.listGrants(None)
      val grants = Seq(
        Grant(Privilege.run_job, SecurableObject.org("acme.com"), Grantee.Org("acme.com")),
        Grant(Privilege.deploy, SecurableObject.project("Daily.Report"), Grantee.User("alice")),
        Grant(Privilege.read, SecurableObject.location("files.eu"), Grantee.Group("a b")),
        Grant(Privilege.usage, SecurableObject.catalog("my.db"), Grantee.User("alice"))
      )
      grants.foreach(ac.grant)
      FileAccessControl(file.toString).listGrants(None) shouldBe before ++ grants
      grants.foreach(ac.revoke)
      FileAccessControl(file.toString).listGrants(None) shouldBe before
    }
  }

  test("should refuse a grant that the file can't hold, and leave the file as it is") {
    withPolicyFile(policyText) { file =>
      val ac    = FileAccessControl(file.toString)
      val reads =
        Seq(
          SecurableObject.schema("lake", "sales.eu"),
          SecurableObject.table("my.db", "main", "orders")
        ).map(Grant(Privilege.read, _, Grantee.User("alice"))) :+
          Grant(Privilege.read, sales, Grantee.User("alice "))
      val good = Grant(Privilege.read, sales, Grantee.User("bob"))
      reads.foreach { g =>
        val e = intercept[WvletLangException](ac.grantAll(Seq(good, g)))
        e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
        e.getMessage shouldContain s"Can't store a grant on ${g.obj}"
      }
      Files.readString(file) shouldBe policyText
    }
  }

  test("should apply an edit that follows a grant at once") {
    withPolicyFile(policyText) { file =>
      val ac =
        new FileAccessControl(file.toString):
          override private[access] def write(text: String): Unit =
            super.write(text)
            Files.writeString(file, "{}")
      ac.grant(Grant(Privilege.write, sales, Grantee.parse("user alice")))
      ac.refresh()
      ac.listGrants(None) shouldBe Nil
    }
  }

  test("should write grants and revokes back to the file") {
    withPolicyFile(policyText) { file =>
      val ac    = FileAccessControl(file.toString)
      val write = Grant(Privilege.write, sales, Grantee.User("alice"))
      ac.grant(write)
      ac.check(alice, sales, Privilege.write) shouldBe true
      // A new instance reads what was written
      FileAccessControl(file.toString).check(alice, sales, Privilege.write) shouldBe true
      Files.readString(file) shouldContain "\"to\": \"user alice\""
      ac.revoke(write)
      FileAccessControl(file.toString).check(alice, sales, Privilege.write) shouldBe false
      FileAccessControl(file.toString).listGrants() shouldBe ac.listGrants()
    }
  }

end FileAccessControlTest
