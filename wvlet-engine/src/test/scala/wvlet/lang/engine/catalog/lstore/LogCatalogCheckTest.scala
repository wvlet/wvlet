package wvlet.lang.engine.catalog.lstore

import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.engine.vector.PType
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LogBatchCodec
import wvlet.lang.lstore.LogFileInfo
import wvlet.lang.lstore.LogOperation
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogTruncationMarks
import wvlet.lang.lstore.LogValue.*
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

/**
  * Data file entries with sizes and checksums, root format 2 with a state hash, and `check` of a
  * whole database, over in-memory storage so they run on every platform
  */
class LogCatalogCheckTest extends UniTest:
  protected def newStorage(): LogStorage = MemoryLogStorage()

  private val t = LogId(1, 0, 0)

  private def hex(bytes: Array[Byte]): String = bytes.map(b => f"${b & 0xff}%02x").mkString

  private def unhex(s: String): Array[Byte] =
    s.grouped(2).map(Integer.parseInt(_, 16).toByte).toArray

  private def opBytes(op: LogOperation): String = hex(
    LogBatchCodec.encodeValue(ArrayValue(LongValue(op.tag) +: op.fields))
  )

  private def committed(c: LogCatalog, ops: CatalogOp*): Long =
    c.commit(ops) match
      case CommitResult.Committed(seq) =>
        seq
      case other =>
        fail(s"Expected a commit: ${other}")

  // Stores a data file of `n` bytes and returns its entry, with column 0 holding `lo` to `hi`
  private def stored(storage: LogStorage, name: String, n: Int, lo: Long, hi: Long): DataFile =
    val path  = s"data/${name}.parquet"
    val bytes = Array.tabulate[Byte](n)(i => (i * 31 + name.length).toByte)
    storage.put(path, bytes)
    DataFile(
      path,
      10,
      n,
      Seq(ColumnStats(0, LongValue(lo), LongValue(hi), 0)),
      Some(LogFiles.checksum(bytes))
    )

  // A table with three inline files, one partition set of two files, a snapshot, and a root
  private def database(): (LogStorage, LogCatalog) =
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    committed(c, CreateTable("t", Seq(ColumnDef("id", "long"))))
    for i <- 0 until 3 do
      committed(c, AddFiles(t, 1, Seq(stored(storage, s"f${i}", 100 + i, i * 10, i * 10 + 9))))
    val inSet   = Seq(stored(storage, "s0", 50, 100, 109), stored(storage, "s1", 60, 110, 119))
    val columns = Seq(0 -> PType.Int64)
    val bytes   = PartitionSets.encode(t.toString, 1, columns, inSet)
    storage.put("partition_sets/1.0.0/set-0.parquet", bytes)
    committed(
      c,
      AttachPartitionSet(
        t,
        1,
        PartitionSets.pointer("partition_sets/1.0.0/set-0.parquet", bytes, Seq(0), inSet)
      )
    )
    committed(c, CreateSnapshot("s", None, c.head))
    c.compact(stateHash = true)
    committed(c, AddFiles(t, 1, Seq(stored(storage, "f3", 120, 30, 39))))
    (storage, c)

  test("should keep the golden bytes of a data file entry with and without a checksum") {
    val stats = Seq(ColumnStats(0, LongValue(1), LongValue(9), 0))
    val none  = AddFiles(t, 1, Seq(DataFile("data/a.parquet", 10, 100, stats)))
    val crc   = AddFiles(t, 1, Seq(DataFile("data/a.parquet", 10, 100, stats, Some(0xcafebabeL))))
    opBytes(CatalogCodec.encode(none)) shouldBe
      "940593010000019195ae646174612f612e706172717565740a64919400010900c0"
    opBytes(CatalogCodec.encode(crc)) shouldBe
      "940593010000019195ae646174612f612e706172717565740a64919400010900cecafebabe"
    CatalogCodec.decode(CatalogCodec.encode(none)) shouldBe none
    CatalogCodec.decode(CatalogCodec.encode(crc)) shouldBe crc
  }

  test("should keep the golden bytes of a root") {
    val set   = PartitionSet("partition_sets/1.0.0/root-3-x-0.parquet", 2, 20, 1234L, Nil)
    val index = RootSetIndex(
      SegmentRef("segments/3-e", 5L, 2),
      FileId(2, 0, 0, 0),
      FileId(3, 0, 0, 0),
      200,
      2,
      2
    )
    val files = SegmentRef("segments/3-b", 2L, 4)
    val r     = CatalogRoot(
      3,
      Map(t -> TableRoot(Seq(RootSet(set, true, Some(index))), Nil)),
      RootState(
        timeMillis = 1000,
        revision = 1,
        retiredBytes = 10,
        retiredFiles = 2,
        SegmentRef("segments/3-a", 1L, 5),
        Map(t -> files),
        Seq(CommitChunk(0, 3, SegmentRef("segments/3-c", 3L, 3), Some(("t1", "t3")))),
        Map(
          LogId(2, 0, 0) -> Seq(WorkspaceChunk("a.md", "b/c.md", SegmentRef("segments/3-d", 4L, 4)))
        )
      ),
      Some("0123456789abcdef")
    )
    hex(CatalogRoots.encode(r)) shouldBe goldenRoot
    CatalogRoots.decode(unhex(goldenRoot)) shouldBe r
    // Before format 3, the sets have no file index
    val format2 = r.copy(
      tables = Map(t -> TableRoot(Seq(RootSet(set, true)), Nil)),
      state = r.state.copy(commits = r.state.commits.map(_.copy(txIds = None))),
      format = 2
    )
    CatalogRoots.decode(unhex(goldenRootFormat2)) shouldBe format2
    // A format 1 root has no workspace chunks: its `relations` segment holds every workspace row
    CatalogRoots.decode(unhex(goldenRootFormat1)) shouldBe
      format2.copy(state = format2.state.copy(workspaces = Map.empty), format = 1)
  }

  test("should read a partition set's checksum column, null when unknown") {
    val files = Seq(
      DataFile("data/a.parquet", 1, 10, Nil, Some(7L)),
      DataFile("data/b.parquet", 1, 20)
    )
    val bytes = PartitionSets.encode("1.0.0", 1, Nil, files)
    PartitionSets.decode(bytes, 1).map(_._2.file) shouldBe files
    val e = PartitionSets.pointer("p", bytes, Nil, files)
    PartitionSets.check(bytes, e, "1.0.0", 1, Nil) shouldBe None
  }

  test("should hash a catalog's reads the same with and without a root, on every platform") {
    val (storage, c) = database()
    c.root.isDefined shouldBe true
    val replay = LogCatalog.open(storage, maxRootSeq = 0)
    replay.root shouldBe None
    for s <- 0L to c.head do
      CatalogStateHash.of(c.at(s)) shouldBe CatalogStateHash.of(replay.at(s))
    CatalogStateHash.of(c.latest) shouldBe goldenStateHash
    c.root.flatMap(_.stateHash) shouldBe Some(CatalogStateHash.of(replay.at(c.root.get.seq)))
  }

  test("should pass a database whose files, sets, log, and roots are intact") {
    val (storage, c) = database()
    c.createBranch("b")
    val b = c.onBranch("b")
    committed(b, AddFiles(t, 1, Seq(stored(storage, "onb", 40, 0, 1))))
    val result = LogCatalogCheck.run(storage)
    result.issues shouldBe Nil
    result.ok shouldBe true
    result.dataFiles shouldBe 7
    result.partitionSets shouldBe 1
    result.branches.map(_.branch) shouldBe Seq("main", "b")
    result.branches.head.stateHash shouldBe Some(CatalogStateHash.of(c.latest))
    result.branches.head.roots shouldBe Seq(c.root.get.seq)
    result.report("db") shouldContain "OK"
    result.toJSON shouldContain "\"ok\":true"
  }

  test("should report truncated, missing, and replaced data files") {
    val (storage, _) = database()
    val f0           = storage.read("data/f0.parquet").get
    storage.put("data/f0.parquet", f0.take(10))
    storage.delete("data/f1.parquet")
    val f2 = storage.read("data/f2.parquet").get
    storage.put("data/f2.parquet", f2.map(b => (b ^ 1).toByte))
    storage.delete("data/s1.parquet")
    val issues = LogCatalogCheck.run(storage).issues.map(i => (i.kind, i.path, i.detail))
    issues.map(i => (i._1, i._2)) shouldBe
      Seq(
        ("data_file", "data/f0.parquet"),
        ("data_file", "data/f1.parquet"),
        ("data_file", "data/f2.parquet"),
        ("data_file", "data/s1.parquet")
      )
    issues(0)._3 shouldContain "is 10 bytes, but its entry records 100"
    issues(1)._3 shouldContain "missing"
    issues(2)._3 shouldContain "checksum"
  }

  test("should report a replaced partition set and a root it can't use") {
    val (storage, c) = database()
    storage.put("partition_sets/1.0.0/set-0.parquet", Array[Byte](1, 2, 3))
    val rootSet = c.root.get.tables.values.flatMap(_.sets).head.set.path
    storage.put(rootSet, Array[Byte](1))
    val kinds = LogCatalogCheck.run(storage).issues.map(i => (i.kind, i.path))
    kinds.contains(("partition_set", "partition_sets/1.0.0/set-0.parquet")) shouldBe true
    kinds.contains(("root", LogStorage.rootPath(c.root.get.seq))) shouldBe true
  }

  test("should report a root whose state hash differs from full replay") {
    val (storage, c) = database()
    val r            = c.root.get
    storage.put(LogStorage.rootPath(r.seq), CatalogRoots.encode(r.copy(stateHash = Some("0" * 16))))
    val issues = LogCatalogCheck.run(storage).issues
    issues.map(_.kind) shouldBe Seq("root")
    issues.head.detail shouldContain s"records state hash ${"0" * 16}"
  }

  test("should pass a branch whose own log was truncated and whose parent's was not") {
    val storage = MemoryLogStorage()
    val main    = LogCatalog.create(storage)
    committed(main, CreateTable("t", Seq(ColumnDef("id", "long"))))
    main.createBranch("b")
    val b = main.onBranch("b")
    for i <- 1 to 5 do
      committed(b, RetireAll(t), AddFiles(t, 1, Seq(stored(storage, s"b${i}", 10, i, i))))
    val later = System.currentTimeMillis() + 2 * LogStorage.GraceMillis
    main.expire(Some(RetentionPolicy(0, 1)), later).logBatches > 0 shouldBe true
    storage.list("log/").nonEmpty shouldBe true
    LogCatalogCheck.run(storage).issues shouldBe Nil
    // A batch missing after the horizon is still an issue
    committed(b, SetProperties(t, Map("a" -> "1")))
    committed(b, SetProperties(t, Map("a" -> "2")))
    storage.delete(storage.list("branches/b/").filter(_.contains("/log/")).sorted.init.last)
    LogCatalogCheck.run(storage).issues.exists(_.detail.contains("are missing")) shouldBe true
  }

  test("should pass an older root whose version lost its partition set to expiry") {
    val storage = MemoryLogStorage()
    val c       = LogCatalog.create(storage)
    committed(c, CreateTable("t", Seq(ColumnDef("c0", "long"))))
    val id                                        = c.latest.tableId("t").get
    def attached(name: String, k: Int): CatalogOp =
      val f     = stored(storage, name, k, k, k)
      val types = Seq(0 -> PType.Int64)
      val path  = s"partition_sets/${id}/${name}.parquet"
      val set   = PartitionSets.encode(id.toString, 1, types, Seq(f))
      storage.put(path, set)
      AttachPartitionSet(id, 1, PartitionSets.pointer(path, set, types.map(_._1), Seq(f)))
    committed(c, attached("a", 1))
    c.compact()
    committed(c, RetireAll(id), attached("b", 2))
    c.expire(Some(RetentionPolicy(0, 1)), System.currentTimeMillis() + 1000).partitionSets shouldBe
      1
    LogCatalogCheck.run(storage).issues shouldBe Nil
    // The same root is an issue while its version is retained
    storage.list(RetentionRecord.folder).foreach(storage.delete)
    LogCatalogCheck.run(storage).issues.map(_.kind).toSet.contains("state") shouldBe true
  }

  test("should check an older root at its own version, and the latest one at the head") {
    val (storage, c) = database()
    val older        = c.root.get
    c.compact(stateHash = true)
    val latest = c.root.get
    committed(c, AddFiles(t, 1, Seq(stored(storage, "f4", 130, 40, 49))))
    older.seq < latest.seq shouldBe true
    val clean = LogCatalogCheck.run(storage)
    clean.issues shouldBe Nil
    clean.branches.head.roots shouldBe Seq(older.seq, latest.seq)
    storage.put(
      LogStorage.rootPath(older.seq),
      CatalogRoots.encode(older.copy(stateHash = Some("0" * 16)))
    )
    val issues = LogCatalogCheck.run(storage).issues
    issues.map(i => (i.kind, i.path)) shouldBe Seq(("root", LogStorage.rootPath(older.seq)))
    issues.head.detail shouldContain s"records state hash ${"0" * 16}"
    // With the latest root unusable, readers fall back to the older one, checked at the head
    storage.put(LogStorage.rootPath(older.seq), CatalogRoots.encode(older))
    val own = latest.state.segments.map(_.path).diff(older.state.segments.map(_.path))
    storage.put(own.head, Array[Byte](1))
    val fallback = LogCatalogCheck.run(storage).issues
    fallback.map(i => (i.kind, i.path)) shouldBe Seq(("root", LogStorage.rootPath(latest.seq)))
    fallback.head.detail shouldContain "is ignored by readers"
  }

  test(
    "should report a data file deleted after the listing as missing, and skip reading one without a checksum"
  ) {
    val storage = MemoryLogStorage()
    val bytes   = Array.fill[Byte](100)(1)
    storage.put("data/x.parquet", bytes)
    LogCatalogCheck.checkDataFile(storage, DataFile("data/x.parquet", 1, 100, Nil, None)) shouldBe
      None
    LogCatalogCheck
      .checkDataFile(storage, DataFile("data/y.parquet", 1, 100, Nil, None))
      .map(_.detail) shouldBe Some("is missing")
  }

  test("should compute a file's checksum from its chunks") {
    val rnd   = scala.util.Random(7)
    val bytes = Array.ofDim[Byte](10000)
    rnd.nextBytes(bytes)
    for chunk <- Seq(1, 7, 64, 1000, 4096, 10000, 20000) do
      LogFiles.checksumOf(bytes.grouped(chunk)) shouldBe (LogFiles.checksum(bytes), 10000L)
    LogFiles.checksumOf(Iterator.empty) shouldBe (LogFiles.checksum(Array.empty[Byte]), 0L)
    val out = java.io.ByteArrayOutputStream()
    // A buffer smaller than some writes and larger than others
    val sum = LogFiles.ChecksumStream(out, bufferSize = 500)
    bytes.grouped(333).foreach(sum.write(_))
    sum.write(bytes.take(1200))
    sum.write(7)
    sum.close()
    sum.close()
    val all = (bytes ++ bytes.take(1200)) :+ 7.toByte
    out.toByteArray.toSeq shouldBe all.toSeq
    (sum.checksum, sum.size) shouldBe (LogFiles.checksum(all), all.length.toLong)
  }

  test("should report that the oldest batches of a log are lost") {
    val storage = MemoryLogStorage()
    val main    = LogCatalog.create(storage)
    committed(main, CreateTable("t", Seq(ColumnDef("id", "long"))))
    main.createBranch("b")
    val b = main.onBranch("b")
    for i <- 1 to 5 do
      committed(b, RetireAll(t), AddFiles(t, 1, Seq(stored(storage, s"b${i}", 10, i, i))))
    val later = System.currentTimeMillis() + 2 * LogStorage.GraceMillis
    main.expire(Some(RetentionPolicy(0, 1)), later).logBatches > 0 shouldBe true
    for i <- 1 to 3 do
      committed(b, SetProperties(t, Map("a" -> i.toString)))
      committed(main, SetProperties(t, Map("a" -> i.toString)))
    main.compact()
    b.compact()
    LogCatalogCheck.run(storage).issues shouldBe Nil
    // Only the log of b was truncated
    storage.delete(LogStorage.logPath(1))
    val lost = LogCatalogCheck.run(storage).issues.filter(_.kind == "log")
    lost.map(_.path) shouldBe Seq(LogStorage.logPath(2))
    lost.head.detail shouldContain "versions 1 to 1 are missing"
    // Without its marks, what is missing can't be told from what was truncated
    storage.put(LogTruncationMarks.path(1), "x".getBytes("UTF-8"))
    val marks = LogCatalogCheck.run(storage).issues
    marks.map(_.kind) shouldBe Seq("state", "state")
    marks.head.detail shouldContain "truncation marks can't be read"
  }

  test("should pass a database whose versions expire while the check reads their files") {
    var onRead: () => Unit = () => ()
    val storage            =
      new MemoryLogStorage:
        override def info(path: String): Option[LogFileInfo] =
          if path.startsWith("data/") then
            val run = onRead
            onRead = () => ()
            run()
          super.info(path)
    val c = LogCatalog.create(storage)
    committed(c, CreateTable("t", Seq(ColumnDef("id", "long"))))
    for i <- 0 to 1 do
      committed(c, RetireAll(t), AddFiles(t, 1, Seq(stored(storage, s"f${i}", 10, i, i))))
    var deleted = 0L
    onRead =
      () =>
        committed(c, RetireAll(t), AddFiles(t, 1, Seq(stored(storage, "f2", 10, 2, 2))))
        deleted =
          c.expire(Some(RetentionPolicy(0, 1)), System.currentTimeMillis() + 1000).files.toLong
    LogCatalogCheck.run(storage).issues shouldBe Nil
    deleted shouldBe 2L
    storage.delete("data/f2.parquet")
    LogCatalogCheck.run(storage).issues.map(_.path) shouldBe Seq("data/f2.parquet")
  }

  test("should leave out a branch that is dropped during the check") {
    Seq("branches/b/", "data/").foreach { at =>
      var onRead: () => Unit          = () => ()
      def reading(path: String): Unit =
        if path.startsWith(at) && !path.endsWith("/branch.json") then
          val run = onRead
          onRead = () => ()
          run()
      val storage =
        new MemoryLogStorage:
          override def read(path: String): Option[Array[Byte]] =
            reading(path)
            super.read(path)
          override def info(path: String): Option[LogFileInfo] =
            reading(path)
            super.info(path)
      val c = LogCatalog.create(storage)
      committed(c, CreateTable("t", Seq(ColumnDef("id", "long"))))
      c.createBranch("b")
      committed(c.onBranch("b"), AddFiles(t, 1, Seq(stored(storage, "fb", 10, 1, 1))))
      var dropped = false
      onRead =
        () =>
          c.dropBranch("b")
          storage.list("branches/b/").foreach(storage.delete)
          storage.delete("data/fb.parquet")
          committed(c, SetProperties(t, Map("a" -> "1")))
          c.expire(Some(RetentionPolicy(0, 1)), System.currentTimeMillis() + 1000)
          dropped = true
      LogCatalogCheck.run(storage).issues shouldBe Nil
      dropped shouldBe true
    }
  }

  test("should report a damaged branch or retention record, and check the rest") {
    val (storage, c) = database()
    c.createBranch("b")
    storage.put("branches/b/branch.json", "{".getBytes("UTF-8"))
    storage.delete("data/f0.parquet")
    LogCatalogCheck.run(storage).issues.map(i => (i.kind, i.path)) shouldBe
      Seq(("state", "branch b"), ("data_file", "data/f0.parquet"))

    val (s2, c2) = database()
    c2.expire(Some(RetentionPolicy(0, 1)), System.currentTimeMillis() + 1000)
    val record = s2.list(RetentionRecord.folder).filter(RetentionRecord.numberOf(_).isDefined).max
    s2.put(record, "{".getBytes("UTF-8"))
    val f3 = s2.read("data/f3.parquet").get
    s2.put("data/f3.parquet", f3.map(b => (b ^ 1).toByte))
    LogCatalogCheck.run(s2).issues.map(i => (i.kind, i.path)) shouldBe
      Seq(("state", RetentionRecord.folder), ("data_file", "data/f3.parquet"))
  }

  test("should report a root whose workspace changes differ from full replay") {
    val storage       = MemoryLogStorage()
    val c             = LogCatalog.create(storage)
    def file(b: Byte) = LogWorkspaces.Upload("a.md", Array[Byte](b))
    val w             = new LogWarehouse("memory", c)
    w.createWorkspace("docs", Map.empty, ifNotExists = false)
    w.putFiles("docs", Seq(file(1)))
    w.putFiles("docs", Seq(file(2)))
    val id      = w.workspaceIdAt("docs", w.catalog.head).get
    val changes = w.catalog.relations.pathChanges
    changes.upsert((id, "a.md"), 2L, w.catalog.head)
    w.catalog.compact()
    LogCatalogCheck.run(storage).issues.map(_.kind) shouldBe Seq("root")
  }

  test("should report a gap and a damaged record in the log") {
    val (storage, c) = database()
    val head         = c.head
    storage.putIfAbsent(LogStorage.logPath(head + 2), storage.read(LogStorage.logPath(head)).get)
    val gap = LogCatalogCheck.run(storage).issues
    gap.map(i => (i.kind, i.path)) shouldBe Seq(("log", LogStorage.logPath(head + 2)))
    gap.head.detail shouldContain s"versions ${head + 1} to ${head + 1} are missing"

    val (s2, c2) = database()
    val next     = LogStorage.logPath(c2.head + 1)
    s2.putIfAbsent(next, Array[Byte](1, 2, 3, 4, 5, 6, 7, 8, 9))
    val damaged = LogCatalogCheck.run(s2).issues
    damaged.map(i => (i.kind, i.path)) shouldBe Seq(("log", next))
    damaged.head.detail shouldContain "Corrupted log record"
  }

  private val goldenRoot =
    "575652540303939193930100009197d927706172746974696f6e5f736574732f312e302e302f72" +
      "6f6f742d332d782d302e706172717565740214cd04d290c39aac7365676d656e74732f332d6505" +
      "0294020000009403000000ccc80202c0c090b03031323334353637383961626364656698cd03e8" +
      "010a0293ac7365676d656e74732f332d61010591929301000093ac7365676d656e74732f332d62" +
      "02049195000393ac7365676d656e74732f332d630303a27431a274339192930200009195a4612e" +
      "6d64a6622f632e6d64ac7365676d656e74732f332d640404c16e7393"

  private val goldenRootFormat2 =
    "575652540302939193930100009196d927706172746974696f6e5f736574732f312e302e302f726f" +
      "6f742d332d782d302e706172717565740214cd04d290c390b0303132333435363738396162636465" +
      "6698cd03e8010a0293ac7365676d656e74732f332d61010591929301000093ac7365676d656e7473" +
      "2f332d6202049193000393ac7365676d656e74732f332d6303039192930200009195a4612e6d64a6" +
      "622f632e6d64ac7365676d656e74732f332d6404048379d6cf"

  private val goldenRootFormat1 =
    "575652540301939193930100009196d927706172746974696f6e5f736574732f312e302e302f726f" +
      "6f742d332d782d302e706172717565740214cd04d290c390b0303132333435363738396162636465" +
      "6697cd03e8010a0293ac7365676d656e74732f332d61010591929301000093ac7365676d656e7473" +
      "2f332d6202049193000393ac7365676d656e74732f332d630303378dfe6a"

  private val goldenStateHash = "fec7282fcd3dcb1d"

end LogCatalogCheckTest
