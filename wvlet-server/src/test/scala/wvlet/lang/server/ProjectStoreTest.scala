package wvlet.lang.server

import wvlet.lang.access.Principal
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
  ): ProjectRevisionInfo = ProjectTestDeploy.deploy(store, manifestText, files, commit, activate)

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
    val p = store.listProjects()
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
      "a:b.wv",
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

  test("refuse a deploy over a limit, and take one at it") {
    def files(sizes: Int*) =
      sizes.zipWithIndex.map((n, i) => DeployFile(s"f${i}.wv", n, Encoding.sha256("x" * n))).toList
    val limits = ProjectStoreLimits()
      .withMaxFileBytes(10)
      .withMaxRevisionBytes(15)
      .withMaxFiles(3)
      .withMaxOpenDeploys(2)
    val store = ProjectStore(newDir, limits = limits)
    def start(name: String, sizes: Int*): DeployStartResponse = store.startDeploy(
      DeployStartRequest(manifest(name), files(sizes*))
    )
    for sizes <- Seq(Seq(11), Seq(10, 6), Seq(1, 1, 1, 1)) do
      statusOf(start("sales", sizes*)) shouldBe ServiceStatus.INVALID_REQUEST_U1
    // A refused deploy isn't counted as unfinished
    val first = start("sales", 10, 5)
    start("other", 1, 1, 1)
    statusOf(start("third", 1)) shouldBe ServiceStatus.RESOURCE_EXHAUSTED_R0
    for (n, i) <- Seq(10, 5).zipWithIndex do
      store.uploadChunk(
        DeployChunkRequest(first.deployId, s"f${i}.wv", 0, Base64.encodeToString("x" * n))
      )
    store.finishDeploy(DeployFinishRequest(first.deployId)).revision shouldBe 1
    start("third", 1).project shouldBe "third"
  }

  test("refuse a chunk over the limit") {
    val store   = ProjectStore(newDir)
    val text    = "x" * (MaxChunkBytes + 1)
    val started = store.startDeploy(
      DeployStartRequest(
        manifest("sales"),
        List(DeployFile("a.wv", text.length, Encoding.sha256(text)))
      )
    )
    def upload(chunk: String) = store.uploadChunk(
      DeployChunkRequest(started.deployId, "a.wv", 0, Base64.encodeToString(chunk))
    )
    statusOf(upload(text)) shouldBe ServiceStatus.INVALID_REQUEST_U1
    upload(text.drop(1)).received shouldBe MaxChunkBytes.toLong
  }

  test("drop unfinished deploys when the store opens again") {
    val dir     = newDir
    val started = ProjectStore(dir).startDeploy(DeployStartRequest(manifest("sales"), Nil))
    val staged  = IOPath.of(dir, ".staging").resolve(started.deployId)
    FileSystem.exists(staged) shouldBe true
    val reopened = ProjectStore(dir)
    FileSystem.exists(staged) shouldBe false
    statusOf(reopened.finishDeploy(DeployFinishRequest(started.deployId))) shouldBe
      ServiceStatus.NOT_FOUND_U5
  }

  test("store nothing when the owner of a new project can't be named") {
    var isAway = true
    val auth   =
      new ProjectAuthorizer:
        override def authorize(access: ProjectAccess): Unit                     = ()
        override def projectCreated(project: String, by: Principal): () => Unit =
          if isAway then
            throw IllegalStateException("the grants are away")
          () => ()
    val store = ProjectStore(newDir, auth)
    intercept[IllegalStateException](deploy(store, manifest("sales"), Map("a.wv" -> "x")))
    store.listProjects() shouldBe Nil
    isAway = false
    deploy(store, manifest("sales"), Map("a.wv" -> "x")).revision shouldBe 1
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
    readOnlyOpen.listProjects().map(_.name) shouldBe List("open")
  }

  test("keep revisions in the folder that projectsDir names") {
    WvletServerConfig(projectsDir = Some("/data/p")).resolvedProjectsDir shouldBe "/data/p"
  }

end ProjectStoreTest
