package wvlet.lang.server

import wvlet.lang.api.v1.project.ProjectApi.*
import wvlet.lang.engine.expr.Encoding
import wvlet.uni.test.UniTest
import wvlet.uni.http.ServiceException
import wvlet.uni.http.ServiceStatus
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.util.Base64

import java.nio.file.Files
import scala.collection.mutable

class ProjectStoreTest extends UniTest:

  private def newDir: String = Files.createTempDirectory("wvlet-project-store-test").toString

  /** Records every authorization question, and denies the given actions */
  private class RecordingAuthorizer(deny: Set[ProjectAction] = Set.empty) extends ProjectAuthorizer:
    val asked                                           = mutable.ListBuffer.empty[ProjectAccess]
    override def authorize(access: ProjectAccess): Unit =
      asked += access
      if deny.contains(access.action) then
        throw ServiceStatus.PERMISSION_DENIED_U14.newException(s"denied: ${access.action}")

  private def manifest(name: String, runAs: Option[String] = None): String =
    val r = runAs.map(a => s""", "runAs": "${a}"""").getOrElse("")
    s"""{ "name": "${name}"${r} }"""

  private def deploy(
      store: ProjectStore,
      manifestText: String,
      files: Map[String, String],
      commit: Option[String] = None,
      activate: Boolean = true
  ): ProjectRevisionInfo =
    val bytes   = files.view.mapValues(_.getBytes("UTF-8")).toMap
    val started = store.startDeploy(
      DeployStartRequest(
        manifest = manifestText,
        files = bytes.map((p, b) => DeployFile(p, b.length.toLong, Encoding.sha256(b))).toList,
        gitCommit = commit,
        deployer = Some("ci")
      )
    )
    bytes.foreach { (p, b) =>
      b.grouped(MaxChunkBytes)
        .foldLeft(0L) { (offset, chunk) =>
          store.uploadChunk(DeployChunkRequest(started.deployId, p, offset, Base64.encode(chunk)))
          offset + chunk.length
        }
    }
    store.finishDeploy(DeployFinishRequest(started.deployId, activate))

  private def statusOf(body: => Any): ServiceStatus = intercept[ServiceException](body).status

  test("store numbered revisions and activate the newest") {
    val store = ProjectStore(newDir)
    val r1    = deploy(store, manifest("sales"), Map("a.wv" -> "from t"), Some("c1"))
    r1.revision shouldBe 1
    r1.active shouldBe true
    r1.gitCommit shouldBe Some("c1")
    r1.deployer shouldBe Some("ci")
    val r2 = deploy(store, manifest("sales"), Map("a.wv" -> "from t2", "m/b.wv" -> "from u"))
    r2.revision shouldBe 2
    r2.fileCount shouldBe 2

    val folder = store.revisionFolder("sales", 2)
    FileSystem.readString(folder.resolve("m").resolve("b.wv")) shouldBe "from u"
    FileSystem.readString(folder.resolve("wvlet.json")) shouldBe manifest("sales")
    FileSystem.readString(store.revisionFolder("sales", 1).resolve("a.wv")) shouldBe "from t"

    store.listRevisions("sales").map(r => (r.revision, r.active)) shouldBe
      List((2, true), (1, false))
    val p = store.listProjects
    p.map(x => (x.name, x.activeRevision, x.latestRevision)) shouldBe List(("sales", Some(2), 2))
  }

  test("roll back by activating an older revision") {
    val store = ProjectStore(newDir)
    deploy(store, manifest("sales"), Map("a.wv" -> "v1"))
    deploy(store, manifest("sales"), Map("a.wv" -> "v2"))
    store.activateRevision("sales", 1).active shouldBe true
    store.activeRevision("sales").map(_.revision) shouldBe Some(1)
    // A new deploy after a rollback gets the next number
    deploy(store, manifest("sales"), Map("a.wv" -> "v3")).revision shouldBe 3
    statusOf(store.activateRevision("sales", 9)) shouldBe ServiceStatus.NOT_FOUND_U5
  }

  test("upload files larger than one chunk") {
    val store = ProjectStore(newDir)
    val big   = "x" * (MaxChunkBytes * 2 + 10)
    val r     = deploy(store, manifest("big"), Map("big.wv" -> big))
    r.totalBytes shouldBe big.length.toLong
    FileSystem.readString(store.revisionFolder("big", 1).resolve("big.wv")) shouldBe big
  }

  test("store an empty file, which gets no chunk") {
    val store = ProjectStore(newDir)
    deploy(store, manifest("sales"), Map("empty.wv" -> "", "a.wv" -> "x")).fileCount shouldBe 2
    FileSystem.readString(store.revisionFolder("sales", 1).resolve("empty.wv")) shouldBe ""
  }

  test("require a project name in the manifest") {
    val store = ProjectStore(newDir)
    statusOf(store.startDeploy(DeployStartRequest("{}", Nil))) shouldBe
      ServiceStatus.INVALID_REQUEST_U1
    statusOf(store.startDeploy(DeployStartRequest("""{"name": "a-b"}""", Nil))) shouldBe
      ServiceStatus.INVALID_REQUEST_U1
  }

  test("reject paths outside the deployed source files") {
    List(
      "/abs.wv",
      "../up.wv",
      "a/../b.wv",
      ".git/x.wv",
      "spec/t.wv",
      "m/target/t.wv",
      "data.csv",
      "a\\b.wv",
      ""
    ).foreach { p =>
      intercept[ServiceException](ProjectStore.validatePath(p))
    }
    ProjectStore.validatePath("models/marts/daily.wv")
    ProjectStore.validatePath("q.sql")
  }

  test("reject a file whose content does not match its hash") {
    val dir     = newDir
    val store   = ProjectStore(dir)
    val started = store.startDeploy(
      DeployStartRequest(manifest("sales"), List(DeployFile("a.wv", 3, Encoding.sha256("abc"))))
    )
    store.uploadChunk(DeployChunkRequest(started.deployId, "a.wv", 0, Base64.encodeToString("abd")))
    statusOf(store.finishDeploy(DeployFinishRequest(started.deployId))) shouldBe
      ServiceStatus.INVALID_REQUEST_U1
    // Nothing was stored, and the deploy is gone
    FileSystem.exists(IOPath.of(dir, "sales")) shouldBe false
    statusOf(store.finishDeploy(DeployFinishRequest(started.deployId))) shouldBe
      ServiceStatus.NOT_FOUND_U5
  }

  test("reject a chunk at the wrong offset or past the declared size") {
    val store   = ProjectStore(newDir)
    val started = store.startDeploy(
      DeployStartRequest(manifest("sales"), List(DeployFile("a.wv", 3, Encoding.sha256("abc"))))
    )
    statusOf(
      store.uploadChunk(DeployChunkRequest(started.deployId, "a.wv", 1, Base64.encodeToString("b")))
    ) shouldBe ServiceStatus.INVALID_REQUEST_U1
    statusOf(
      store.uploadChunk(
        DeployChunkRequest(started.deployId, "a.wv", 0, Base64.encodeToString("abcd"))
      )
    ) shouldBe ServiceStatus.INVALID_REQUEST_U1
  }

  test("drop deploys left unfinished past their time limit") {
    var now     = 0L
    val store   = ProjectStore(newDir, nowMillis = () => now)
    val started = store.startDeploy(DeployStartRequest(manifest("sales"), Nil))
    now += ProjectStoreLimits().deployTtlMillis + 1
    statusOf(store.finishDeploy(DeployFinishRequest(started.deployId))) shouldBe
      ServiceStatus.NOT_FOUND_U5
  }

  test("ask create, deploy, and changeRunAs on deploys and rollbacks") {
    val auth                                       = RecordingAuthorizer()
    val store                                      = ProjectStore(newDir, auth)
    def actions(body: => Any): List[ProjectAction] =
      auth.asked.clear()
      body
      auth.asked.map(_.action).distinct.toList

    // A first deploy that sets runAs picks an identity
    actions(deploy(store, manifest("etl", Some("svc-a")), Map("a.wv" -> "1"))) shouldBe
      List(ProjectAction.Create, ProjectAction.ChangeRunAs)
    actions(deploy(store, manifest("etl", Some("svc-a")), Map("a.wv" -> "2"))) shouldBe
      List(ProjectAction.Deploy)
    actions(deploy(store, manifest("etl", Some("svc-b")), Map("a.wv" -> "3"))) shouldBe
      List(ProjectAction.Deploy, ProjectAction.ChangeRunAs)
    auth.asked.find(_.action == ProjectAction.ChangeRunAs).flatMap(_.runAs) shouldBe Some("svc-b")
    // Rolling back to a revision with another runAs changes the identity too
    actions(store.activateRevision("etl", 2)) shouldBe
      List(ProjectAction.Activate, ProjectAction.ChangeRunAs)
    actions(store.activateRevision("etl", 1)) shouldBe List(ProjectAction.Activate)
    actions(store.listRevisions("etl")) shouldBe List(ProjectAction.Read)
  }

  test("store nothing when the authorizer denies") {
    val dir   = newDir
    val store = ProjectStore(dir, RecordingAuthorizer(deny = Set(ProjectAction.ChangeRunAs)))
    statusOf(deploy(store, manifest("etl", Some("svc")), Map("a.wv" -> "1"))) shouldBe
      ServiceStatus.PERMISSION_DENIED_U14
    FileSystem.exists(IOPath.of(dir, "etl")) shouldBe false
    // Without runAs, nothing asks for changeRunAs
    deploy(store, manifest("etl"), Map("a.wv" -> "1")).revision shouldBe 1
    deploy(store, manifest("etl"), Map("a.wv" -> "2"))
    statusOf(
      ProjectStore(dir, RecordingAuthorizer(deny = Set(ProjectAction.Activate))).activateRevision(
        "etl",
        1
      )
    ) shouldBe ServiceStatus.PERMISSION_DENIED_U14
    store.activeRevision("etl").map(_.revision) shouldBe Some(2)
  }

  test("ask changeRunAs only for a revision that becomes active") {
    val store = ProjectStore(newDir, RecordingAuthorizer(deny = Set(ProjectAction.ChangeRunAs)))
    val r     = deploy(store, manifest("etl", Some("svc")), Map("a.wv" -> "1"), activate = false)
    r.active shouldBe false
    statusOf(store.activateRevision("etl", 1)) shouldBe ServiceStatus.PERMISSION_DENIED_U14
  }

  test("list only the projects the authorizer lets the caller read") {
    val dir = newDir
    val all = ProjectStore(dir)
    deploy(all, manifest("open"), Map("a.wv" -> "1"))
    deploy(all, manifest("secret"), Map("a.wv" -> "1"))
    val readOnlyOpen = ProjectStore(
      dir,
      (access: ProjectAccess) =>
        if access.project == "secret" then
          throw ServiceStatus.PERMISSION_DENIED_U14.newException("denied")
    )
    readOnlyOpen.listProjects.map(_.name) shouldBe List("open")
  }

  test("keep revisions outside the disposable target folder by default") {
    WvletServerConfig(workDir = "/srv/w").resolvedProjectsDir shouldBe "/srv/w/.wvlet/projects"
    WvletServerConfig(projectsDir = Some("/data/p")).resolvedProjectsDir shouldBe "/data/p"
  }

end ProjectStoreTest
