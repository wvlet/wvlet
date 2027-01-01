package wvlet.lang.engine.catalog.lstore

import wvlet.lang.engine.catalog.lstore.LogWorkspaces.Upload
import wvlet.lang.lstore.LogStorage
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

import java.nio.charset.StandardCharsets

/** Text files of workspaces in tests, each read or write in a session of its own */
object WorkspaceFixture:
  def bytes(s: String): Array[Byte] = s.getBytes(StandardCharsets.UTF_8)

  def upload(path: String, s: String): Upload = Upload(path, bytes(s))

  /** A new session on a branch of the database in `storage`, as of the latest version */
  def open(storage: LogStorage, branch: String = "main"): LogWarehouse = onBranch(
    new LogWarehouse("memory", LogCatalog.open(storage)),
    branch
  )

  /** A new session on a branch of the database in folder `root`, as another writer has */
  def writer(root: String, branch: String = "main"): LogWarehouse = onBranch(
    new LogWarehouse(root, LogWarehouse.open(root)),
    branch
  )

  private def onBranch(w: LogWarehouse, branch: String): LogWarehouse =
    if branch != "main" then
      w.useBranch(branch)
    w

  /** The latest text of a file of workspace `docs` */
  def headText(root: String, path: String, branch: String = "main"): String =
    val w = writer(root, branch)
    String(w.readFile("docs", path, w.catalog.head)._2, StandardCharsets.UTF_8)

end WorkspaceFixture

/** The branches of the database in `storage`, whose workspace `docs` has text files */
trait WorkspaceBranches:
  def storage: LogStorage

  def on(branch: String): LogWarehouse = WorkspaceFixture.open(storage, branch)

  /** Creates the database with an empty workspace */
  def createDocs(): Unit =
    LogCatalog.create(storage)
    on("main").createWorkspace("docs", Map.empty, ifNotExists = false)

  /** Puts the files on a branch as one commit, and returns its version */
  def put(branch: String, files: (String, String)*): Long = putAs(
    s"${branch}: ${files.map(_._1).mkString}",
    branch,
    files
  )

  protected def putAs(message: String, branch: String, files: Seq[(String, String)]): Long =
    val w = on(branch)
    w.putFiles("docs", files.map(WorkspaceFixture.upload(_, _)), Some(message))
    w.catalog.head

  /** The latest files of a workspace on a branch */
  def files(branch: String, workspace: String = "docs"): Map[String, String] =
    val w    = on(branch)
    val head = w.catalog.head
    w.catalog
      .latest
      .entries(w.workspaceIdAt(workspace, head).get)
      .map((p, _) => p -> String(w.readFile(workspace, p, head)._2, StandardCharsets.UTF_8))
      .toMap

end WorkspaceBranches

/** New databases with a workspace `docs`, in folders under `target/` */
trait WorkspaceFolders(name: String):
  private val base: String = s"target/${name}/${System.nanoTime()}"
  private var n            = 0

  /** The folder of a new database, whose first commit has these files if there are any */
  protected def newDatabase(files: Upload*): String =
    n += 1
    val root = s"${base}/db${n}"
    FileSystem.createDirectoryIfNotExists(IOPath.parse(root))
    val w = LogWarehouse(root)
    w.createWorkspace("docs", Map.empty, ifNotExists = false)
    if files.nonEmpty then
      w.putFiles("docs", files, Some("first"))
    root

  /** A folder that doesn't exist yet */
  protected def folder(): IOPath = IOPath.parse(s"${base}/wc${n}-${System.nanoTime()}")

end WorkspaceFolders
