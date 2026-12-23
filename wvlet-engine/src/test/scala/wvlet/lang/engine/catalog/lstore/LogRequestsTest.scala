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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.FaultPlan
import wvlet.lang.lstore.FaultyLogStorage
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.lang.lstore.SimulatedCrash
import wvlet.lang.lstore.StorageCall
import wvlet.lang.lstore.StorageFault
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

/**
  * Attempts of one request commit at most once (`Requests.run_once`), and transactions carry
  * metadata
  */
class LogRequestsTest extends UniTest:
  protected def newStorage(): LogStorage = MemoryLogStorage()

  private def committed(r: CommitResult): Long =
    r match
      case CommitResult.Committed(seq) =>
        seq
      case other =>
        fail(s"Expected a commit: ${other}")

  private def newCatalog(storage: LogStorage): LogCatalog =
    val c = LogCatalog.create(storage)
    committed(c.commit(Seq(CreateTable("t", Seq(ColumnDef("x", "int"))))))
    c

  private def tableOf(c: LogCatalog): LogId = c.latest.tableId("t").get

  // An attempt that only appends one file, named as the warehouse names data files
  private def attempt(
      c: LogCatalog,
      request: Option[String],
      metadata: Map[String, String] = Map.empty
  ): StagedChanges =
    val tx = c.begin(requestId = request, metadata = metadata)
    val t  = tableOf(c)
    tx.append(AddFiles(t, 1, Seq(DataFile(s"data/${t}/${tx.attemptId}-0.parquet", 1, 10))))
    tx

  private def files(c: LogCatalog): Seq[String] =
    c.latest.files(tableOf(c)).map(_._2.file.path).toSeq

  // What a restarted task does: stops when its request committed, and does the work otherwise
  private def runTask(c: LogCatalog, request: String): Long = c
    .committedRequest(request)
    .getOrElse(committed(attempt(c, Some(request)).commit()))

  test("should accept a ULID or a UUIDv7 as a request id, and nothing else") {
    val ulid = ULID.newULIDString
    RequestId.txIdOf(ulid) shouldBe ulid
    RequestId.txIdOf(ulid.toUpperCase) shouldBe ulid
    // The same 128 bits: the example of RFC 9562, A.6
    val uuid = "017f22e2-79b0-7cc3-98c4-dc0c0c07398f"
    RequestId.txIdOf(uuid) shouldBe "01fwhe4ydgfk1shh6w1g60eecf"
    RequestId.txIdOf(uuid.toUpperCase) shouldBe RequestId.txIdOf(uuid)
    Seq(
      "",
      "load-2026-12-23",
      "2ed6657d-e927-568b-95e1-2665a8aea6a2", // version 5, made from a name
      "919108f7-52d1-4320-9bac-f847db4148a8", // version 4
      uuid.replace("-", ""),
      ulid.drop(1),
      "8ZZZZZZZZZZZZZZZZZZZZZZZZZ" // over 128 bits
    ).foreach { id =>
      intercept[WvletLangException](RequestId.txIdOf(id)).statusCode shouldBe
        StatusCode.INVALID_ARGUMENT
    }
  }

  test("should commit one of two attempts of a request, and tell the other its version") {
    val storage  = newStorage()
    val c1       = newCatalog(storage)
    val c2       = LogCatalog.open(storage)
    val request  = "019B4C22-79B0-7CC3-98C4-DC0C0C07398F"
    val (a1, a2) = (attempt(c1, Some(request)), attempt(c2, Some(request)))
    a1.attemptId == a2.attemptId shouldBe false
    val seq = committed(a2.commit())
    committed(a1.commit()) shouldBe seq
    c1.head shouldBe seq
    files(c1).size shouldBe 1
    files(c1).head shouldContain a2.attemptId
    StagedChanges.pending(c1) shouldBe Nil
    // A restart learns it before any work, in either form of the id
    LogCatalog.open(storage).committedRequest(request) shouldBe Some(seq)
    LogCatalog.open(storage).committedRequest(request.toLowerCase) shouldBe Some(seq)
    // Without a request id, both commit
    val (b1, b2) = (attempt(c1, None), attempt(c2, None))
    committed(b1.commit()) shouldBe seq + 1
    committed(b2.commit()) shouldBe seq + 2
    files(c1).size shouldBe 3
  }

  test("should commit one attempt when the other wins the race for the version") {
    val racing  = RacingStorage(newStorage())
    val c1      = newCatalog(racing)
    val c2      = LogCatalog.open(racing)
    val request = ULID.newULIDString
    val a1      = attempt(c1, Some(request))
    val a2      = attempt(c2, Some(request))
    var winner  = -1L
    // The other attempt commits between this one's validation and its put
    racing.before = Some(() => winner = committed(a2.commit()))
    committed(a1.commit()) shouldBe winner
    winner > 0 shouldBe true
    c1.lostRaces shouldBe 1L
    files(c1).size shouldBe 1
  }

  test("should notice an attempt that commits while another one begins") {
    // Commits the other attempt just before the second read of the log's next batch
    val storage                   = newStorage()
    var probes                    = -1
    var other: Option[() => Unit] = None
    val probing                   =
      new LogStorage:
        override def read(path: String): Option[Array[Byte]] =
          if probes >= 0 && path.startsWith("log/") then
            probes += 1
            if probes == 2 then
              other.foreach(_())
          storage.read(path)
        override def list(prefix: String, after: Option[String], limit: Int): Seq[String] = storage
          .list(prefix, after, limit)
        override def put(path: String, bytes: Array[Byte]): Unit = storage.put(path, bytes)
        override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean = storage.putIfAbsent(
          path,
          bytes
        )
        override def delete(path: String): Unit = storage.delete(path)
    newCatalog(storage)
    val request = ULID.newULIDString
    val w       = new LogWarehouse("unused", LogCatalog.open(probing))
    var winner  = -1L
    other = Some(() => winner = runTask(LogCatalog.open(storage), request))
    probes = 0
    w.beginRequest(request) shouldBe Some(winner)
    winner > 0 shouldBe true
    w.inTransaction shouldBe false
  }

  test("should commit one of two attempts in one batch") {
    val c       = newCatalog(newStorage())
    val request = ULID.newULIDString
    val as      = Seq.fill(2)(attempt(c, Some(request)))
    val before  = c.head
    c.commitAll(as.map(_.toTransaction)) match
      case Seq(CommitResult.Committed(seq), CommitResult.Conflict(reason)) =>
        seq shouldBe before + 1
        reason shouldContain "already committed"
      case other =>
        fail(s"Expected one commit: ${other}")
    // The loser's own commit call then learns the version
    committed(as(1).commit()) shouldBe before + 1
    files(c).size shouldBe 1
  }

  test("should commit once when a task restarts after a crash or a lost reply at any write") {
    val faults = Seq(
      StorageFault.CrashBefore,
      StorageFault.CrashAfter,
      StorageFault.FailBefore,
      StorageFault.DropAck,
      StorageFault.Delay,
      StorageFault.Duplicate
    )
    for fault <- faults do
      // The writes of an attempt: its staged file, the log batch, and the staged file's removal
      var write = 0
      var fired = true
      while fired do
        val storage = newStorage()
        newCatalog(storage)
        val request         = ULID.newULIDString
        var writes          = 0
        val plan: FaultPlan =
          (call, _) =>
            if call == StorageCall.Put || call == StorageCall.PutIfAbsent then
              writes += 1
              Option.when(writes == write + 1)(fault)
            else
              None
        val faulty = FaultyLogStorage(storage, plan)
        try
          runTask(LogCatalog.open(faulty), request)
        catch
          case _: SimulatedCrash | _: java.io.IOException =>
            ()
        fired = writes > write
        val restarted = LogCatalog.open(storage)
        val seq       = runTask(restarted, request)
        // A write still in flight lands late
        faulty.releaseHeld()
        val last = LogCatalog.open(storage)
        (fault, write, files(last).size) shouldBe (fault, write, 1)
        last.committedRequest(request) shouldBe Some(seq)
        write += 1
      write > 3 shouldBe true
    end for
  }

  test("should keep the request id and metadata of a changeset another process resumes") {
    val storage = newStorage()
    val c       = newCatalog(storage)
    val request = ULID.newULIDString
    val a       = attempt(c, Some(request), Map("task" -> "load"))
    val b       = attempt(c, Some(request))
    val c2      = LogCatalog.open(storage)
    val resumed = StagedChanges.resume(c2, a.attemptId)
    resumed.txId shouldBe request
    resumed.metadata shouldBe Map("task" -> "load")
    resumed.operations shouldBe a.operations
    val seq = committed(resumed.commit())
    committed(b.commit()) shouldBe seq
    files(c).size shouldBe 1
    StagedChanges.pending(c) shouldBe Nil
  }

  test("should remember a request that a root covers") {
    val storage  = newStorage()
    val c        = newCatalog(storage)
    val requests = (1 to 20).map(_ => ULID.newULIDString)
    c.rootSetFiles = 4
    val seqs = requests.map { r =>
      val seq = runTask(c, r)
      if seq % 5 == 0 then
        c.compact()
      seq
    }
    c.compact()
    val opened = LogCatalog.open(storage)
    opened.root.map(_.seq) shouldBe Some(c.head)
    requests.map(opened.committedRequest) shouldBe seqs.map(Some(_))
    requests.map(r => committed(attempt(opened, Some(r)).commit())) shouldBe seqs
    opened.head shouldBe c.head
    files(opened).size shouldBe requests.size
  }

  test("should forget a request below the horizon, even one a snapshot still pins") {
    val storage = newStorage()
    val c       = newCatalog(storage)
    val request = ULID.newULIDString
    val seq     = runTask(c, request)
    committed(c.commit(Seq(CreateSnapshot("s", None, seq))))
    committed(c.commit(Seq(SetHorizon(seq))))
    c.committedRequest(request) shouldBe Some(seq)
    committed(c.commit(Seq(SetHorizon(seq + 1))))
    c.compact()
    for x <- Seq(c, LogCatalog.open(storage)) do
      x.latest.commit(request).map(_.seq) shouldBe Some(seq)
      x.committedRequest(request) shouldBe None
    // The check before the work and the commit rule agree
    val again = runTask(c, request)
    again > seq shouldBe true
    c.committedRequest(request) shouldBe Some(again)
    LogCatalog.open(storage).committedRequest(request) shouldBe Some(again)
  }

  test("should know on a branch the requests its parent committed before the fork") {
    val c               = newCatalog(newStorage())
    val (before, after) = (ULID.newULIDString, ULID.newULIDString)
    val seq             = runTask(c, before)
    c.createBranch("exp")
    val later = runTask(c, after)
    val exp   = c.onBranch("exp")
    exp.committedRequest(before) shouldBe Some(seq)
    exp.committedRequest(after) shouldBe None
    runTask(exp, after)
    c.committedRequest(after) shouldBe Some(later)
  }

  test("should read no root file to commit without a request id after requests committed") {
    var segments = 0
    val counting =
      new LogStorage:
        private val s                                        = newStorage()
        override def read(path: String): Option[Array[Byte]] =
          if path.startsWith("segments/") then
            segments += 1
          s.read(path)
        override def list(prefix: String, after: Option[String], limit: Int): Seq[String] = s.list(
          prefix,
          after,
          limit
        )
        override def put(path: String, bytes: Array[Byte]): Unit            = s.put(path, bytes)
        override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean = s.putIfAbsent(
          path,
          bytes
        )
        override def delete(path: String): Unit = s.delete(path)
    val c = newCatalog(counting)
    (1 to 10).foreach(_ => runTask(c, ULID.newULIDString))
    c.compact()
    val opened = LogCatalog.open(counting)
    val tx     = Seq.fill(3)(attempt(opened, None))
    segments = 0
    tx.foreach(a => committed(a.commit()))
    segments shouldBe 0
  }

  test("should refuse workspace files in a request") {
    val c = newCatalog(newStorage())
    committed(c.commit(Seq(CreateWorkspace("w", Map.empty))))
    val w  = c.latest.workspaces.next()._1
    val tx = c.begin(requestId = Some(ULID.newULIDString))
    intercept[WvletLangException](tx.stage(Seq(PutFiles(w, Nil)))).statusCode shouldBe
      StatusCode.NOT_IMPLEMENTED
  }

  test("should record metadata, which needs a reader feature from its first commit on") {
    val storage = newStorage()
    val c       = newCatalog(storage)
    committed(attempt(c, Some(ULID.newULIDString)).commit())
    // A request id alone keeps the database readable by older builds
    c.protocol.revision shouldBe 1L
    val metadata = Map("task" -> "load", "attempt" -> "2", "a" -> "")
    val seq      = committed(attempt(c, None, metadata).commit())
    c.protocol.readerFeatures.keySet shouldBe Set("transaction_metadata")
    val older = LogProtocol.Support(known = Set(LogProtocol.ColumnarRoots))
    intercept[WvletLangException](LogCatalog.open(storage, support = older)).statusCode shouldBe
      StatusCode.UNSUPPORTED_LOG_FORMAT
    val opened = LogCatalog.open(storage)
    LogChangesets.read(opened, seq - 2, seq).map(_.metadata) shouldBe
      Seq(None, Some(Seq(Seq("a", ""), Seq("attempt", "2"), Seq("task", "load"))))
    files(opened).size shouldBe 2
    // `system.changesets`, newest first
    val table = LogChangesets.table(opened, opened.latest, "changesets", "main")
    table.schema.fields.last.name shouldBe "metadata"
  }

  test("should refuse invalid metadata before any work") {
    val c = newCatalog(newStorage())
    for m <- Seq(Map("" -> "x"), Map("k" -> "x" * 70000)) do
      intercept[WvletLangException](c.begin(metadata = m)).statusCode shouldBe
        StatusCode.INVALID_ARGUMENT
      // The commit rule refuses it too, whatever wrote it
      c.commit(Seq(TransactionMetadata(m))).isInstanceOf[CommitResult.Conflict] shouldBe true
    c.commit(Seq(TransactionMetadata(Map("a" -> "1")), TransactionMetadata(Map("b" -> "2")))) match
      case CommitResult.Conflict(reason) =>
        reason shouldContain "at most one metadata"
      case other =>
        fail(s"Expected a conflict: ${other}")
  }

end LogRequestsTest
