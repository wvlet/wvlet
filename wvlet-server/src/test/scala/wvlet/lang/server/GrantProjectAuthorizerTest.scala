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
package wvlet.lang.server

import wvlet.lang.server.auth.ApiKeyAuthenticator
import wvlet.lang.server.auth.ApiKeyEntry
import wvlet.lang.access.*
import wvlet.lang.api.v1.project.ProjectApi.*
import wvlet.lang.engine.expr.Encoding
import wvlet.uni.http.ServiceException
import wvlet.uni.http.ServiceStatus
import wvlet.uni.test.UniTest
import wvlet.uni.util.Base64

import java.io.IOException
import java.nio.file.Files

class GrantProjectAuthorizerTest extends UniTest:
  private val alice  = Principal("alice", org = Some("acme"))
  private val bob    = Principal("bob", org = Some("acme"))
  private val ci     = Principal("ci-finance", org = Some("acme"))
  private val carol  = Principal("carol", org = Some("acme"))
  private val nobody = Principal("nobody")

  private def grantOf(privilege: String, on: String, to: String): Grant = Grant(
    Privilege.parse(privilege),
    SecurableObject.parse(on),
    Grantee.parse(to)
  )

  private def newStore(
      storage: Option[ProjectRecords] = None
  ): (ProjectStore, InMemoryAccessControl) =
    val access = InMemoryAccessControl(
      AccessPolicy(
        admins = Set("root"),
        orgAdmins = Map("acme" -> Set("carol", "alan"), "other" -> Set("oscar")),
        grants = Seq(grantOf("create", "org acme", "user alice"))
      )
    )
    val dir  = Files.createTempDirectory("wvlet-project-grants-test").toString
    val keys = ApiKeyAuthenticator(
      Seq(
        key("svc-finance", Some("acme")),
        key("dave", Some("other")),
        key("eve", Some("acme")),
        key("eve", Some("other")),
        key("frank", None)
      )
    )
    (ProjectStore(dir, ProjectAuthorizer.of(access, keys.orgsOf), storage = storage), access)

  private def key(user: String, org: Option[String]): ApiKeyEntry = ApiKeyEntry(
    ApiKeyAuthenticator.sha256Hex(s"${user} of ${org}"),
    user,
    org = org
  )

  private def manifest(runAs: Option[String] = None): String =
    val r = runAs.map(u => s""", "runAs": "${u}"""").getOrElse("")
    s"""{"name": "etl"${r}}"""

  private def deployAs(
      store: ProjectStore,
      principal: Principal,
      runAs: Option[String] = None
  ): ProjectRevisionInfo = ProjectTestDeploy.deploy(
    store,
    manifest(runAs),
    Map("a.wv" -> "from t"),
    principal = principal
  )

  private def denied(body: => Any): Unit =
    intercept[ServiceException](body).status shouldBe ServiceStatus.PERMISSION_DENIED_U14

  test("should let only a holder of create on the org create a project, as its owner") {
    val (store, access) = newStore()
    denied(deployAs(store, bob))
    denied(deployAs(store, nobody))
    val r = deployAs(store, alice)
    r.deployer shouldBe Some("alice")
    access.check(alice, SecurableObject.project("etl"), Privilege.ownership) shouldBe true
    store.listProjects(alice).map(_.name) shouldBe List("etl")
    store.listProjects(bob) shouldBe Nil
  }

  test("should give nobody a project whose first revision could not be stored") {
    val records = FailingProjectRecords(
      Files.createTempDirectory("wvlet-project-grants-records").toString
    )
    val (store, access)          = newStore(Some(records))
    val owns                     = grantOf("ownership", "project etl", "user alice")
    def deployFails(): Exception =
      records.addsToFail.set(1)
      intercept[IOException](deployAs(store, alice))
    deployFails().getMessage shouldContain "the storage is away"
    access.listGrants() shouldNotContain owns
    // An owner that an operator named before stays
    access.grant(owns)
    deployFails()
    access.listGrants() shouldContain owns
    deployAs(store, alice).revision shouldBe 1
    // A later revision that fails takes nothing away
    deployFails()
    access.listGrants() shouldContain owns
  }

  test("should need deploy to push a revision or roll back, and any grant to list it") {
    val (store, access) = newStore()
    deployAs(store, alice)
    denied(deployAs(store, ci))
    denied(store.listRevisions("etl", ci))
    access.grant(grantOf("deploy", "project etl", "user ci-finance"))
    deployAs(store, ci).revision shouldBe 2
    store.activateRevision("etl", 1, ci).revision shouldBe 1
    access.grant(grantOf("trigger", "project etl", "user bob"))
    store.listRevisions("etl", bob).size shouldBe 2
    denied(store.activateRevision("etl", 2, bob))
  }

  test("should need ownership to change runAs, and an org admin to run as another user") {
    val (store, access) = newStore()
    // The creator may run the project as itself
    deployAs(store, alice, runAs = Some("alice"))
    access.grant(grantOf("deploy", "project etl", "user ci-finance"))
    denied(deployAs(store, ci, runAs = Some("ci-finance")))
    // An owner still needs an org admin to set another user's identity
    denied(deployAs(store, alice, runAs = Some("svc-finance")))
    access.grant(grantOf("ownership", "project etl", "user carol"))
    // Not even an org admin may hand out a server admin's identity
    denied(deployAs(store, carol, runAs = Some("root")))
    deployAs(store, carol, runAs = Some("svc-finance")).runAs shouldBe Some("svc-finance")
    // Unchanged runAs needs only deploy
    deployAs(store, ci, runAs = Some("svc-finance")).revision shouldBe 3
    denied(store.activateRevision("etl", 1, ci))
  }

  test("should let an org admin set runAs only to a user known to be in their org alone") {
    val (store, access) = newStore()
    deployAs(store, alice)
    access.grant(grantOf("ownership", "project etl", "user carol"))
    // Of another org, of both, of none, unknown, and the admin of another org
    for user <- Seq("dave", "eve", "frank", "mallory", "oscar") do
      denied(deployAs(store, carol, runAs = Some(user)))
    for user <- Seq("svc-finance", "alan", "carol") do
      deployAs(store, carol, runAs = Some(user)).runAs shouldBe Some(user)
    // A server admin may name anyone
    val root = Principal("root")
    deployAs(store, root, runAs = Some("dave")).runAs shouldBe Some("dave")
  }

  test("should hide another principal's deploy in progress") {
    val (store, _) = newStore()
    val started    = store.startDeploy(
      DeployStartRequest(
        manifest = manifest(),
        files = List(DeployFile("a.wv", 1, Encoding.sha256("x"))),
        deployer = Some("x")
      ),
      alice
    )
    val chunk = DeployChunkRequest(started.deployId, "a.wv", 0, Base64.encodeToString("x"))
    intercept[ServiceException](store.uploadChunk(chunk, bob)).status shouldBe
      ServiceStatus.NOT_FOUND_U5
    store.uploadChunk(chunk, alice)
    intercept[ServiceException](store.finishDeploy(DeployFinishRequest(started.deployId), bob))
      .status shouldBe ServiceStatus.NOT_FOUND_U5
    store.finishDeploy(DeployFinishRequest(started.deployId), alice).revision shouldBe 1
  }

  test("should keep project names case-sensitive") {
    val (store, access) = newStore()
    deployAs(store, alice)
    access.check(alice, SecurableObject.project("ETL"), Privilege.ownership) shouldBe false
  }

  test("should allow everything without an access policy") {
    ProjectAuthorizer.of(AccessControl.allowAll) shouldBe ProjectAuthorizer.allowAll
  }

end GrantProjectAuthorizerTest
