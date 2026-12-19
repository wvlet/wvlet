package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.lstore.LogWarehouse.ResolveUsing
import wvlet.lang.engine.catalog.lstore.LogWorkspaces.Upload
import wvlet.lang.engine.catalog.lstore.StagedMerges.Outcome
import wvlet.lang.engine.catalog.lstore.WorkspaceMerge.Conflict
import wvlet.lang.engine.catalog.lstore.WorkspaceMerge.ConflictReason
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

import java.nio.charset.StandardCharsets

class WorkspaceMergeTest extends UniTest:
  private val day = 24 * 3600 * 1000L

  private val expireAll = Some(RetentionPolicy().withDays(0).withVersions(1).withDroppedDays(0))

  private def bytes(s: String): Array[Byte] = s.getBytes(StandardCharsets.UTF_8)

  private def open(storage: LogStorage, branch: String = "main"): LogWarehouse =
    val w = new LogWarehouse("memory", LogCatalog.open(storage))
    if branch != "main" then
      w.useBranch(branch)
    w

  // Each call is a new session, as of the latest version
  private class Db(val storage: LogStorage = MemoryLogStorage()):
    LogCatalog.create(storage)
    def on(branch: String): LogWarehouse = open(storage, branch)
    def put(branch: String, path: String, s: String, workspace: String = "docs"): Unit = on(branch)
      .putFiles(workspace, Seq(Upload(path, bytes(s))), Some(s"${branch}: ${path}"))

    def remove(branch: String, path: String): Unit = on(branch).removeFiles("docs", Seq(path))
    def files(branch: String, workspace: String = "docs"): Map[String, String] =
      val w    = on(branch)
      val head = w.catalog.head
      w.catalog
        .latest
        .entries(w.workspaceIdAt(workspace, head).get)
        .map((p, _) => p -> String(w.readFile(workspace, p, head)._2, StandardCharsets.UTF_8))
        .toMap

    def merge(source: String, into: String = "main"): Outcome = on(into).mergeBranch(source)
    def resolve(path: String, using: ResolveUsing): Outcome   = on("main").resolveConflict(
      "docs",
      path,
      using
    )

  // Main with workspace docs of these files, and branch dev of it
  private def withDev(files: (String, String)*)(using
      storage: LogStorage = MemoryLogStorage()
  ): Db =
    val db = Db(storage)
    db.on("main").createWorkspace("docs", Map.empty, ifNotExists = false)
    db.on("main").putFiles("docs", files.map((p, s) => Upload(p, bytes(s))))
    db.on("main").catalog.createBranch("dev")
    db

  private def merged(o: Outcome): Long =
    o match
      case Outcome.Merged(v, _) =>
        v
      case other =>
        fail(s"Expected a merge: ${other}")

  private def conflicts(o: Outcome): Seq[Conflict] =
    o match
      case Outcome.Conflicts(_, cs, _) =>
        cs
      case other =>
        fail(s"Expected conflicts: ${other}")

  private def reasons(o: Outcome): Seq[(String, ConflictReason)] = conflicts(o).map(c =>
    c.path -> c.reason
  )

  private def failure(body: => Any): String = intercept[WvletLangException](body).getMessage

  private val lines = "1\n2\n3\n4\n5\n6\n7\n8\n"

  test("should merge files by path and text by line, as one commit") {
    val db = withDev("both.md" -> lines, "ours.md" -> "a", "theirs.md" -> "a", "gone.md" -> "a")
    db.put("main", "both.md", lines.replace("1\n", "one\n"))
    db.put("main", "ours.md", "ours")
    db.put("main", "same.md", "same")
    db.put("dev", "both.md", lines.replace("8\n", "eight\n"))
    db.put("dev", "theirs.md", "theirs")
    db.put("dev", "new.md", "new")
    db.put("dev", "same.md", "same")
    db.remove("dev", "gone.md")
    val devHead = db.on("dev").catalog.head
    val before  = db.on("main").catalog.head
    val seq     = merged(db.merge("dev"))
    seq shouldBe before + 1
    db.files("main") shouldBe
      Map(
        "both.md"   -> lines.replace("1\n", "one\n").replace("8\n", "eight\n"),
        "ours.md"   -> "ours",
        "theirs.md" -> "theirs",
        "new.md"    -> "new",
        "same.md"   -> "same"
      )
    val w  = db.on("main")
    val cs = LogChangesets.read(w.catalog, seq - 1, seq).head
    cs.message shouldBe Some("Merge branch 'dev' into main")
    cs.merge.map(m => (m.name, m.seq)) shouldBe Some("dev" -> devHead)
    // A file only the source changed is taken by reference
    val id = w.workspaceIdAt("docs", seq).get
    w.catalog.latest.entry(id, "new.md").map(_.objectPath) shouldBe
      db.on("dev").catalog.latest.entry(id, "new.md").map(_.objectPath)
    db.merge("dev") shouldBe Outcome.UpToDate
  }

  test("should merge later changes only from the last merge on, in both directions") {
    val db = withDev("a.md" -> lines)
    db.put("dev", "a.md", lines.replace("1\n", "one\n"))
    merged(db.merge("dev"))
    // Main undoes dev's change: the next merge doesn't bring it back
    db.put("main", "a.md", lines)
    db.put("dev", "b.md", "b")
    merged(db.merge("dev"))
    db.files("main") shouldBe Map("a.md" -> lines, "b.md" -> "b")
    merged(db.merge("main", into = "dev"))
    db.files("dev") shouldBe db.files("main")
  }

  test("should merge mode and metadata apart from the content") {
    val db = withDev("a.sh" -> "a")
    def entry(branch: String, s: String, mode: String, kv: (String, String)*) = db
      .on(branch)
      .putFiles("docs", Seq(Upload("a.sh", bytes(s), None, mode, kv)))
    entry("main", "a", WorkspaceEntry.ExecutableMode, "x" -> "1")
    entry("dev", "b", WorkspaceEntry.FileMode, "y"        -> "2")
    merged(db.merge("dev"))
    val w = db.on("main")
    val e = w.readFile("docs", "a.sh", w.catalog.head)._1
    (e.mode, e.metadata) shouldBe (WorkspaceEntry.ExecutableMode, Seq("x" -> "1", "y" -> "2"))
    db.files("main") shouldBe Map("a.sh" -> "b")
    entry("main", "b", WorkspaceEntry.ExecutableMode, "x" -> "3")
    entry("dev", "b", WorkspaceEntry.FileMode, "x"        -> "4")
    reasons(db.merge("dev")) shouldBe Seq("a.sh" -> ConflictReason.Attributes)
  }

  test("should stage conflicts and commit once the last one is resolved") {
    val db = withDev("text.md" -> "a\n", "bin.png" -> "a", "gone.md" -> "a", "dir" -> "a")
    for b <- Seq("main", "dev") do
      db.put(b, "text.md", s"${b}\n")
      db.put(b, "bin.png", b)
    db.remove("main", "gone.md")
    db.put("dev", "gone.md", "changed")
    db.put("dev", "clean.md", "clean")
    val head = db.on("main").catalog.head
    reasons(db.merge("dev")) shouldBe
      Seq(
        "bin.png" -> ConflictReason.Binary,
        "gone.md" -> ConflictReason.Deleted,
        "text.md" -> ConflictReason.Text
      )
    db.on("main").catalog.head shouldBe head
    val rows =
      db.on("main")
        .systemTableOnBranch("merge_conflicts", "main", "c")
        .get
        .scan(ScanSpec())
        .flatMap(b => (0 until b.size).map(i => b.columns.map(_.get(i))))
        .toSeq
    val text = StagedMerges.conflictSchema.fields.indexWhere(_.name == "text")
    rows.size shouldBe 3
    rows(2)(text).toString shouldContain "<<<<<<< ours"
    reasons(db.resolve("bin.png", ResolveUsing.Theirs)) shouldBe
      Seq("gone.md" -> ConflictReason.Deleted, "text.md" -> ConflictReason.Text)
    failure(db.resolve("nothing.md", ResolveUsing.Ours)) shouldContain "nothing.md"
    failure(
      db.resolve("text.md", ResolveUsing.File(bytes("<<<<<<< ours\nmain\n=======\n")))
    ) shouldContain "conflict markers"
    conflicts(db.resolve("text.md", ResolveUsing.File(bytes("both\n")))).size shouldBe 1
    merged(db.resolve("gone.md", ResolveUsing.Ours)) shouldBe head + 1
    db.files("main") shouldBe
      Map("text.md" -> "both\n", "bin.png" -> "dev", "dir" -> "a", "clean.md" -> "clean")
    StagedMerges.of(db.on("main").catalog) shouldBe Nil
    db.merge("dev") shouldBe Outcome.UpToDate
  }

  test("should report a file at the other side's folder") {
    val db = withDev("x" -> "a")
    db.put("main", "docs/a.md", "a")
    db.put("dev", "docs", "a file")
    reasons(db.merge("dev")) shouldBe Seq("docs" -> ConflictReason.Folder)
    failure(db.resolve("docs", ResolveUsing.Theirs)) shouldContain "in the way of a folder"
    merged(db.resolve("docs", ResolveUsing.Ours))
    db.files("main") shouldBe Map("x" -> "a", "docs/a.md" -> "a")
    // The source replaced a file the target changed by a folder: settling the file decides both
    val db2 = withDev("d" -> "a")
    db2.put("main", "d", "ours")
    db2.remove("dev", "d")
    db2.put("dev", "d/e.md", "e")
    reasons(db2.merge("dev")) shouldBe
      Seq("d" -> ConflictReason.Deleted, "d/e.md" -> ConflictReason.Folder)
    merged(db2.resolve("d", ResolveUsing.Theirs))
    db2.files("main") shouldBe Map("d/e.md" -> "e")
    // Without the source's file when that was settled first
    val db3 = withDev("d" -> "a")
    db3.put("main", "d", "ours")
    db3.remove("dev", "d")
    db3.put("dev", "d/e.md", "e")
    conflicts(db3.merge("dev"))
    conflicts(db3.resolve("d/e.md", ResolveUsing.Ours)).size shouldBe 1
    merged(db3.resolve("d", ResolveUsing.Theirs))
    db3.files("main") shouldBe Map.empty
  }

  test("should reopen a resolved conflict when the target changes the path again") {
    val db = withDev("a.md" -> "a", "b.md" -> "b")
    for
      b <- Seq("main", "dev")
      p <- Seq("a.md", "b.md")
    do
      db.put(b, p, s"${b} ${p}")
    conflicts(db.merge("dev")).size shouldBe 2
    conflicts(db.resolve("a.md", ResolveUsing.Theirs)).size shouldBe 1
    db.put("main", "a.md", "again")
    db.put("main", "c.md", "kept")
    reasons(db.resolve("b.md", ResolveUsing.Theirs)) shouldBe Seq("a.md" -> ConflictReason.Text)
    merged(db.resolve("a.md", ResolveUsing.Ours))
    db.files("main") shouldBe Map("a.md" -> "again", "b.md" -> "dev b.md", "c.md" -> "kept")
  }

  test("should take the source's new head when a staged merge runs again") {
    val db = withDev("a.md" -> "a")
    Seq("main", "dev").foreach(b => db.put(b, "a.md", b))
    conflicts(db.merge("dev"))
    db.put("dev", "later.md", "later")
    conflicts(db.merge("dev")).map(_.path) shouldBe Seq("a.md")
    merged(db.resolve("a.md", ResolveUsing.Theirs))
    db.files("main") shouldBe Map("a.md" -> "dev", "later.md" -> "later")
    db.merge("dev") shouldBe Outcome.UpToDate
  }

  test("should abort a staged merge") {
    val db = withDev("a.md" -> "a")
    Seq("main", "dev").foreach(b => db.put(b, "a.md", b))
    conflicts(db.merge("dev"))
    val id = db.on("main").abortMerge()
    failure(db.on("main").abortMerge()) shouldContain "No staged merge"
    failure(db.on("main").abortMerge(Some(id))) shouldContain "was aborted"
    db.files("main") shouldBe Map("a.md" -> "main")
    conflicts(db.merge("dev")).size shouldBe 1
  }

  // Runs `body` once, before the first put of a path that `when` accepts
  private class MoveTargetStorage(inner: LogStorage, when: String => Boolean) extends LogStorage:
    var body: Option[() => Unit]         = None
    private def hook(path: String): Unit =
      if when(path) then
        val b = body
        body = None
        b.foreach(_())

    override def read(path: String): Option[Array[Byte]]                = inner.read(path)
    override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean =
      hook(path)
      inner.putIfAbsent(path, bytes)

    override def list(prefix: String, after: Option[String], limit: Int): Seq[String] = inner.list(
      prefix,
      after,
      limit
    )

    override def put(path: String, bytes: Array[Byte]): Unit =
      hook(path)
      inner.put(path, bytes)

    override def delete(path: String): Unit = inner.delete(path)
    override def info(path: String)         = inner.info(path)

  // Runs `after` once, after the first record of a staged merge is put
  private class RecordHook(inner: LogStorage) extends LogStorage:
    var after: Option[() => Unit]                        = None
    override def read(path: String): Option[Array[Byte]] = inner.read(path)
    override def list(prefix: String, after: Option[String], limit: Int): Seq[String] = inner.list(
      prefix,
      after,
      limit
    )

    override def put(path: String, bytes: Array[Byte]): Unit            = inner.put(path, bytes)
    override def delete(path: String): Unit                             = inner.delete(path)
    override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean =
      val done = inner.putIfAbsent(path, bytes)
      if path.startsWith(StagedMerges.folder) then
        val hook = after
        after = None
        hook.foreach(_())
      done

  // A database whose merge of dev writes a line merge of a.md, and what runs during that upload
  private def racing(during: Db => Unit): (Db, Outcome) =
    val inner = MemoryLogStorage()
    val db    = withDev("a.md" -> lines, "b.md" -> "b")(using inner)
    db.put("main", "a.md", lines.replace("1\n", "one\n"))
    db.put("dev", "a.md", lines.replace("8\n", "eight\n"))
    db.put("dev", "b.md", "dev")
    val hooked = MoveTargetStorage(inner, _.startsWith("workspaces/"))
    hooked.body = Some(() => during(db))
    val w = open(hooked)
    (db, w.mergeBranch("dev"))

  test("should merge again when the target moves before the commit") {
    // Another path: the merge lands after it. A merged path: it merges the new content
    val (db, o) = racing(_.put("main", "c.md", "c"))
    merged(o)
    db.files("main")("c.md") shouldBe "c"
    val (db2, o2) = racing(_.put("main", "a.md", lines.replace("2\n", "two\n")))
    merged(o2)
    db2.files("main")("a.md") shouldBe lines.replace("2\n", "two\n").replace("8\n", "eight\n")
    // A change that conflicts stages the merge
    val (db3, o3) = racing(_.put("main", "b.md", "main"))
    reasons(o3) shouldBe Seq("b.md" -> ConflictReason.Text)
    // A rename the merge would overwrite
    val db5 = withDev("a.md" -> "a")(using MemoryLogStorage())
    val id5 = db5.on("main").workspaceIdAt("docs", db5.on("main").catalog.head).get
    db5.on("dev").catalog.commit(Seq(CatalogOp.RenameTable(id5, "papers", None)))
    val log = RacingStorage(db5.storage)
    log.before = Some(() =>
      db5.on("main").catalog.commit(Seq(CatalogOp.RenameTable(id5, "notes", None)))
    )
    failure(open(log).mergeBranch("dev")) shouldContain "another name on each branch"
    db5.on("main").workspaceKeys shouldBe Seq("notes")
    // The same merge by another process
    val (db4, o4) = racing(db => merged(db.merge("dev")))
    o4 shouldBe Outcome.UpToDate
    db4.on("main").catalog.latest.merges.size shouldBe 1
  }

  test("should land a staged merge once when two sessions resolve its last conflict") {
    val inner = MemoryLogStorage()
    val db    = withDev("a.md" -> lines, "b.md" -> "b")(using inner)
    Seq("main", "dev").foreach(b => db.put(b, "b.md", b))
    db.put("main", "a.md", lines.replace("1\n", "one\n"))
    db.put("dev", "a.md", lines.replace("8\n", "eight\n"))
    conflicts(db.merge("dev"))
    val hooked = MoveTargetStorage(inner, _.startsWith("workspaces/"))
    hooked.body = Some(() => merged(db.resolve("b.md", ResolveUsing.Theirs)))
    val first = open(hooked).resolveConflict("docs", "b.md", ResolveUsing.Ours)
    merged(first) shouldBe db.on("main").catalog.head
    db.on("main").catalog.latest.merges.size shouldBe 1
    db.files("main") shouldBe
      Map("a.md" -> lines.replace("1\n", "one\n").replace("8\n", "eight\n"), "b.md" -> "dev")
  }

  test("should tell a session its resolution landed when another one committed the merge") {
    val db = withDev("a.md" -> "a", "b.md" -> "b")
    for
      b <- Seq("main", "dev")
      p <- Seq("a.md", "b.md")
    do
      db.put(b, p, b)
    conflicts(db.merge("dev"))
    val hooked = RecordHook(db.storage)
    // Between this session's record and its commit, the other one settles b.md and commits
    hooked.after = Some(() => merged(db.resolve("b.md", ResolveUsing.Theirs)))
    merged(open(hooked).resolveConflict("docs", "a.md", ResolveUsing.Theirs)) shouldBe
      db.on("main").catalog.head
    db.files("main") shouldBe Map("a.md" -> "dev", "b.md" -> "dev")
  }

  test("should keep the attributes both sides merged to for a file that settles a conflict") {
    val db = withDev("x.sh" -> "a")
    db.put("main", "x.sh", "main")
    db.on("dev")
      .putFiles(
        "docs",
        Seq(Upload("x.sh", bytes("dev"), None, WorkspaceEntry.ExecutableMode, Seq("k" -> "v")))
      )
    reasons(db.merge("dev")).size shouldBe 1
    merged(db.resolve("x.sh", ResolveUsing.File(bytes("both"))))
    val w = db.on("main")
    val e = w.readFile("docs", "x.sh", w.catalog.head)._1
    (e.mode, e.metadata) shouldBe (WorkspaceEntry.ExecutableMode, Seq("k" -> "v"))
  }

  test("should skip a record it can't read") {
    val db = withDev("a.md" -> "a")
    Seq("main", "dev").foreach(b => db.put(b, "a.md", b))
    db.storage.put(StagedMerges.path("main", "later", 1), bytes("""{"kind":"later"}"""))
    conflicts(db.merge("dev")).size shouldBe 1
    db.on("main").catalog.expire(expireAll)
    merged(db.resolve("a.md", ResolveUsing.Ours))
  }

  test("should merge workspaces that swapped names") {
    val db = withDev("a.md" -> "docs")
    db.on("main").createWorkspace("notes", Map.empty, ifNotExists = false)
    db.put("main", "n.md", "notes", "notes")
    merged(db.merge("main", into = "dev"))
    val dev           = db.on("dev").catalog
    def id(n: String) = dev.latest.tableId(n).get
    val (docs, notes) = (id("docs"), id("notes"))
    Seq(docs -> "tmp", notes -> "docs", docs -> "notes").foreach((w, n) =>
      dev.commit(Seq(CatalogOp.RenameTable(w, n, None)))
    )
    merged(db.merge("dev"))
    db.files("main", "docs") shouldBe Map("n.md" -> "notes")
    db.files("main", "notes") shouldBe Map("a.md" -> "docs")
  }

  test("should end a staged merge that outlives the grace period, and collect it") {
    val storage = MemoryLogStorage()
    val db      = withDev("a.md" -> "a", "b.md" -> "b")(using storage)
    for
      b <- Seq("main", "dev")
      p <- Seq("a.md", "b.md")
    do
      db.put(b, p, s"${b} ${p}")
    val source = db.on("dev").catalog.head
    conflicts(db.merge("dev"))
    db.resolve("a.md", ResolveUsing.File(bytes("resolved")))
    db.put("dev", "a.md", "later")
    db.put("dev", "a.md", "latest")
    val w   = db.on("main")
    val id  = w.workspaceIdAt("docs", w.catalog.head).get
    val now = System.currentTimeMillis()
    // While it is open, expiry keeps the version it merges and the files uploaded for it
    w.catalog.expire(expireAll, now + 2 * day)
    db.on("dev").catalog.floor.of(id) shouldBe source
    merged(db.resolve("b.md", ResolveUsing.Ours))
    db.files("main") shouldBe Map("a.md" -> "resolved", "b.md" -> "main b.md")

    val first   = conflicts(db.merge("dev"))
    val staged  = StagedMerges.of(db.on("main").catalog).head
    val path    = storage.list(s"${StagedMerges.folder}main/${staged.id}/").head
    val expired = staged.run.copy(time = staged.run.time - LogStorage.GraceMillis - 1)
    first.nonEmpty shouldBe true
    storage.put(path, StagedMerges.encode(expired))
    StagedMerges.of(db.on("main").catalog) shouldBe Nil
    val main = db.on("main").catalog
    failure(
      StagedMerges.resolve(main, id, "a.md", Some(staged.id))((_, _) =>
        WorkspaceMerge.Resolution.Ours
      )
    ) shouldContain "has expired"
    // Merging again stages another one
    conflicts(db.merge("dev"))
    StagedMerges.of(main).map(_.id) shouldNotContain staged.id
    main.expire(None, now + 30 * day)
    storage.list(StagedMerges.folder) shouldBe Nil
  }

  test("should read a merge after its source branch was dropped and its files collected") {
    val db = withDev("a.md" -> "a")
    db.put("dev", "b.md", "from dev")
    merged(db.merge("dev"))
    db.on("main").catalog.dropBranch("dev")
    val now = System.currentTimeMillis()
    (1 to 4).foreach(i => db.on("main").catalog.expire(expireAll, now + i * 10 * day))
    db.files("main") shouldBe Map("a.md" -> "a", "b.md" -> "from dev")
    // A staged merge of a dropped branch can only be aborted
    val db2 = withDev("a.md" -> "a")
    Seq("main", "dev").foreach(b => db2.put(b, "a.md", b))
    conflicts(db2.merge("dev"))
    db2.on("main").catalog.dropBranch("dev")
    failure(db2.resolve("a.md", ResolveUsing.Ours)) shouldContain "was dropped"
    db2.on("main").abortMerge()
  }

  test("should merge two ways when the base's log is gone") {
    val db = withDev("a.md" -> "a", "same.md" -> "same")
    db.on("main").catalog.createBranch("qa")
    db.put("dev", "b.md", "b")
    merged(db.merge("dev"))
    merged(db.merge("dev", into = "qa"))
    db.put("qa", "a.md", "qa")
    db.on("main").catalog.dropBranch("dev")
    reasons(db.merge("qa")) shouldBe Seq("a.md" -> ConflictReason.NoBase)
    failure(db.resolve("a.md", ResolveUsing.Base)) shouldContain "can't be read"
    merged(db.resolve("a.md", ResolveUsing.Theirs))
    db.files("main") shouldBe Map("a.md" -> "qa", "same.md" -> "same", "b.md" -> "b")
  }

  test("should fail a criss-cross merge naming the common ancestors") {
    val db = withDev("a.md" -> "a")
    db.put("main", "m.md", "m")
    db.put("dev", "d.md", "d")
    val (m, d) = (db.on("main").catalog, db.on("dev").catalog)
    val (x, y) = (m.head, d.head)
    // Each branch merges the other's version from before the other's merge
    merged(db.merge("dev"))
    WorkspaceMerge.run(WorkspaceMerge.Side(m, x), d, "cross", "cross", "t")
    val message = failure(db.merge("dev"))
    message shouldContain s"main@${x}"
    message shouldContain s"dev@${y}"
  }

  test("should fail a merge whose branches changed a table and name it") {
    val db = withDev("a.md" -> "a")
    db.put("dev", "b.md", "b")
    db.on("dev").catalog.commit(Seq(CatalogOp.CreateTable("events", Seq(ColumnDef("id", "int")))))
    failure(db.merge("dev")) shouldContain "branch dev changed table events"
    db.put("main", "c.md", "c")
    failure(db.merge("main", into = "dev")) shouldContain "branch dev changed table events"
    db.files("main") shouldBe Map("a.md" -> "a", "c.md" -> "c")
  }

  test("should leave git sync tables out of merges and picks") {
    val db = withDev("a.md" -> "a")
    db.on("main").catalog.createBranch("other")
    db.on("dev").createSyncTable("docs$git", git.GitSync.schema)
    // An import on dev: a file and a row of the sync table in one transaction
    val dev = db.on("dev")
    val v   = dev.importChangeset(
      "docs",
      "docs$git",
      Seq(Upload("b.md", bytes("b"))),
      Nil,
      "Imported\n",
      "Ann <ann@example.com>",
      git.GitSync.schema,
      Seq("a" * 40, "import", "repo", "main", null, null, null, null, "", "", ""),
      dev.catalog.head
    )
    db.on("dev").catalog.commit(Seq(CatalogOp.CreateTable("dev$git", Seq(ColumnDef("id", "int")))))
    db.put("main", "c.md", "c")
    db.on("main").createSyncTable("main$git", git.GitSync.schema)
    merged(db.merge("dev"))
    db.files("main") shouldBe Map("a.md" -> "a", "b.md" -> "b", "c.md" -> "c")
    db.on("main").catalog.latest.tableNamed("dev$git", None) shouldBe None
    merged(db.merge("main", into = "dev"))
    db.on("dev").catalog.latest.tableNamed("main$git", None) shouldBe None
    // A pick of the import takes its file, not its row
    merged(db.on("other").pickChangeset(WorkspaceMerge.PickOp.CherryPick, v, None, Some("dev")))
    db.files("other") shouldBe Map("a.md" -> "a", "b.md" -> "b")
  }

  test("should reserve table names ending in $git for git sync") {
    val db     = withDev("a.md" -> "a")
    val schema = git.GitSync.schema
    failure(db.on("main").create("t$git", schema, Map.empty, replace = false)) shouldContain
      "reserved for git sync"
    db.on("main").create("t", schema, Map.empty, replace = false)
    failure(db.on("main").rename("t", "t$GIT")) shouldContain "reserved for git sync"
    db.on("main").createSyncTable("docs$git", schema)
    db.on("main").createSyncTable("docs$git", schema)
    db.on("main").exists("docs$git") shouldBe true
  }

  test("should follow workspaces created, renamed, or dropped on one side") {
    val db = withDev("a.md" -> "a")
    db.on("main").createWorkspace("old", Map.empty, ifNotExists = false)
    db.put("main", "o.md", "o", "old")
    merged(db.merge("main", into = "dev"))
    db.on("dev").createWorkspace("fresh", Map("k" -> "v"), ifNotExists = false)
    db.put("dev", "f.md", "f", "fresh")
    db.on("dev").dropWorkspace("old", ifExists = false)
    val dev = db.on("dev").catalog
    val id  = db.on("dev").workspaceIdAt("docs", dev.head).get
    dev.commit(Seq(CatalogOp.RenameTable(id, "papers", None)))
    merged(db.merge("dev"))
    db.on("main").workspaceKeys shouldBe Seq("fresh", "papers")
    db.files("main", "fresh") shouldBe Map("f.md" -> "f")
    db.files("main", "papers") shouldBe Map("a.md" -> "a")
    // Later merges pair the copies of the created workspace in both directions
    db.put("dev", "f.md", "f2", "fresh")
    merged(db.merge("dev"))
    db.files("main", "fresh") shouldBe Map("f.md" -> "f2")
    db.put("main", "g.md", "g", "fresh")
    merged(db.merge("main", into = "dev"))
    db.files("dev", "fresh") shouldBe Map("f.md" -> "f2", "g.md" -> "g")
    db.on("dev").workspaceKeys shouldBe Seq("fresh", "papers")
  }

  test("should fail on names taken on both sides and on a drop against a change") {
    val db = withDev("a.md" -> "a")
    Seq("main", "dev").foreach(b => db.on(b).createWorkspace("notes", Map.empty, false))
    failure(db.merge("dev")) shouldContain "named notes"
    val db2 = withDev("a.md" -> "a")
    db2.on("dev").dropWorkspace("docs", ifExists = false)
    db2.put("main", "a.md", "changed")
    failure(db2.merge("dev")) shouldContain "was dropped on dev and changed on main"
    failure(db2.merge("main", into = "dev")) shouldContain "was dropped on dev and changed on main"
    StagedMerges.of(db2.on("main").catalog) shouldBe Nil
  }

  test("should merge into a main that takes only merges") {
    val db = Db()
    db.on("main")
      .createWorkspace("docs", Map("workspace.main_commits" -> "merges"), ifNotExists = false)
    db.on("main").catalog.createBranch("dev")
    db.put("dev", "a.md", "a")
    failure(db.put("main", "a.md", "direct")) shouldContain "only by merges"
    merged(db.merge("dev"))
    db.files("main") shouldBe Map("a.md" -> "a")
  }

  test("should follow a workspace with a subscription, waking on its commits only") {
    val db = withDev("a.md" -> "a")
    db.on("main").createWorkspace("other", Map.empty, ifNotExists = false)
    val m = db.on("main")
    m.createSubscription("docs_feed", Seq("docs"))
    db.put("main", "b.md", "b", workspace = "other")
    m.subscriptionPending("docs_feed", "docs")._1 shouldBe None
    db.put("main", "c.md", "c")
    val (pending, known) = m.subscriptionPending("docs_feed", "docs")
    val (from, head)     = pending.get
    m.advanceSubscriptionFrom("docs_feed", head, known)
    m.subscriptionPending("docs_feed", "docs")._1 shouldBe None
    from < head shouldBe true
  }

end WorkspaceMergeTest
