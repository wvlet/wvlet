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
import wvlet.lang.compiler.pipeline.IncrementalState
import wvlet.lang.compiler.pipeline.SourceState
import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

/**
  * Subscriptions: their records, the retention pin on the tables they follow, stale marks past
  * `max_lag`, creation racing an expiry pass, and garbage collection of their records
  */
class LogSubscriptionsTest extends UniTest:
  private val cols  = Seq(ColumnDef("id", "long"))
  private val grace = LogStorage.GraceMillis
  private val day   = 24L * 3600 * 1000
  // Every version but the latest expires at this time, unless a subscription pins it
  private def soon: Long = System.currentTimeMillis() + 1000
  private val keepLast   = Some(RetentionPolicy(0, 1))

  private def committed(r: CommitResult): Long =
    r match
      case CommitResult.Committed(seq) =>
        seq
      case other =>
        fail(s"Expected a commit: ${other}")

  private def file(storage: LogStorage, path: String): DataFile =
    storage.put(path, Array.fill(10)(1.toByte))
    DataFile(path, 1, 10, Nil)

  // A catalog with tables t and u, each replaced by a new file `n` times
  private def setup(n: Int = 3): (LogStorage, LogCatalog, LogId, LogId) =
    val storage = MemoryLogStorage()
    val c       = LogCatalog.create(storage)
    committed(c.commit(Seq(CreateTable("t", cols), CreateTable("u", cols))))
    val t = c.latest.tableId("t").get
    val u = c.latest.tableId("u").get
    for i <- 1 to n do
      replace(storage, c, t, s"t${i}")
    (storage, c, t, u)

  private def replace(storage: LogStorage, c: LogCatalog, t: LogId, name: String): Long = committed(
    c.commit(Seq(RetireAll(t), AddFiles(t, 1, Seq(file(storage, s"data/${name}")))))
  )

  private def expectCode(code: StatusCode)(body: => Any): WvletLangException =
    val e = intercept[WvletLangException](body)
    e.statusCode shouldBe code
    e

  test("should list what a subscription follows by the names that statements take") {
    val (_, c, t, u) = setup()
    committed(c.commit(Seq(CreateSchema("s"), CreateWorkspace("docs", Map.empty))))
    committed(c.commit(Seq(RenameTable(u, "u", c.latest.schemaRows.headOption.map(_._1)))))
    val docs = c.latest.workspaces.toSeq.head._1
    LogSubscriptions.create(c, "etl", Seq(t, u, docs))
    LogSystemTables.subscriptionRows(c).map(_(1)) shouldBe Seq("t, s.u, docs")
    committed(c.commit(Seq(DropTable(t))))
    LogSystemTables.subscriptionRows(c).map(_(1)) shouldBe Seq(s"${t}, s.u, docs")
  }

  test("should create, advance, drop, and create a subscription again") {
    val (storage, c, t, _) = setup()
    val s                  = LogSubscriptions.create(c, "etl", Seq(t))
    s.version shouldBe c.head
    s.tables shouldBe Seq(t)
    s.maxLagMillis shouldBe LogSubscriptions.DefaultMaxLagMillis
    storage.list("subscriptions/main/etl/") shouldBe
      Seq("subscriptions/main/etl/00000000000000000001.json")
    expectCode(StatusCode.SUBSCRIPTION_ALREADY_EXISTS)(LogSubscriptions.create(c, "etl", Nil))
    val head = replace(storage, c, t, "t9")
    LogSubscriptions.advance(c, "etl", head).version shouldBe head
    LogSubscriptions.live(c, "etl")._2.version shouldBe head
    expectCode(StatusCode.INVALID_ARGUMENT)(LogSubscriptions.advance(c, "etl", head - 1))
    expectCode(StatusCode.INVALID_ARGUMENT)(LogSubscriptions.advance(c, "etl", head + 1))
    LogSubscriptions.of(c).map(_.name) shouldBe Seq("etl")
    LogSubscriptions.drop(c, "etl")
    LogSubscriptions.of(c) shouldBe Nil
    expectCode(StatusCode.SUBSCRIPTION_NOT_FOUND)(LogSubscriptions.live(c, "etl"))
    expectCode(StatusCode.SUBSCRIPTION_NOT_FOUND)(LogSubscriptions.drop(c, "etl"))
    // The next record re-creates the name
    LogSubscriptions.create(c, "etl", Nil).tables shouldBe Nil
    LogSubscriptions.latest(storage, "subscriptions/main/", "etl").map(_._1) shouldBe Some(4L)
    expectCode(StatusCode.INVALID_ARGUMENT)(LogSubscriptions.create(c, "Bad-Name", Nil))
  }

  test("should read a record round trip and find later records from a known one") {
    val (storage, c, t, u) = setup(1)
    LogSubscriptions.create(c, "etl", Seq(u, t), maxLagMillis = 3 * day)
    val known = LogSubscriptions.latest(storage, "subscriptions/main/", "etl").get
    known._2.tables shouldBe Seq(t, u).sorted
    LogSubscriptions.decode(known._2.encode) shouldBe known._2
    replace(storage, c, t, "t9")
    LogSubscriptions.advance(c, "etl", c.head)
    // Read on from the known record, without listing
    LogSubscriptions.latest(storage, "subscriptions/main/", "etl", Some(known)).map(_._1) shouldBe
      Some(2L)
  }

  test("should keep the files a subscription's changes read while other versions expire") {
    val (storage, c, t, u) = setup()
    LogSubscriptions.create(c, "etl", Seq(t))
    val cursor = c.head
    for i <- 4 to 6 do
      replace(storage, c, t, s"t${i}")
      replace(storage, c, u, s"u${i}")
    val r = c.expire(keepLast, now = soon)
    // Table t keeps every version from the cursor; u only its latest
    c.floor.of(t) shouldBe cursor
    c.floor.of(u) shouldBe c.head
    r.floor shouldBe c.head
    storage.list("data/").sorted shouldBe
      (Seq("data/t3") ++ (4 to 6).map(i => s"data/t${i}") :+ "data/u6").sorted
    CatalogExpiry.checkRetained(c, Some(t), cursor, "t")
    // Advancing moves the floor on at the next pass
    LogSubscriptions.advance(c, "etl", c.head - 2)
    c.expire(keepLast, now = soon)
    c.floor.of(t) shouldBe c.head - 2
    storage.list("data/").sorted shouldBe Seq("data/t5", "data/t6", "data/u6")
  }

  test("should hold the whole branch's floor for a subscription of every table") {
    val (storage, c, t, u) = setup()
    LogSubscriptions.create(c, "all", Nil)
    val cursor = c.head
    replace(storage, c, t, "t4")
    replace(storage, c, u, "u4")
    c.expire(keepLast, now = soon).floor shouldBe cursor
    c.floor.of(u) shouldBe cursor
  }

  test("should never mark a caught-up subscription of a quiet table stale") {
    val (storage, c, t, u) = setup()
    LogSubscriptions.create(c, "etl", Seq(u), maxLagMillis = 1)
    // Only t changes after the cursor
    replace(storage, c, t, "t4")
    c.expire(keepLast, now = soon + 30 * day)
    LogSubscriptions.live(c, "etl")._2.isLive shouldBe true
  }

  test("should mark a stalled subscription stale, pin for a grace period, then release") {
    val (storage, c, t, _) = setup()
    LogSubscriptions.create(c, "etl", Seq(t), maxLagMillis = day)
    val cursor = c.head
    replace(storage, c, t, "t4")
    replace(storage, c, t, "t5")
    // Within max_lag: pinned and live
    c.expire(keepLast, now = soon)
    LogSubscriptions.live(c, "etl")._2.isLive shouldBe true
    val stalled = soon + 2 * day
    c.expire(keepLast, now = stalled)
    expectCode(StatusCode.SUBSCRIPTION_EXPIRED)(LogSubscriptions.live(c, "etl"))
    expectCode(StatusCode.SUBSCRIPTION_EXPIRED)(LogSubscriptions.advance(c, "etl", c.head))
    // A read that began before the stale record finishes within a grace period: still pinned
    c.expire(keepLast, now = stalled + grace / 2)
    c.floor.of(t) shouldBe cursor
    storage.list("data/").sorted shouldBe Seq("data/t3", "data/t4", "data/t5")
    // After the grace period, the floor moves on
    // (a pass past the grace period also commits a horizon after the floor)
    val released = c.expire(keepLast, now = stalled + grace + 1000)
    c.floor.of(t) shouldBe released.floor
    storage.list("data/").sorted shouldBe Seq("data/t5")
    // A dropped stale subscription can be created again
    LogSubscriptions.drop(c, "etl")
    LogSubscriptions.create(c, "etl", Seq(t)).version shouldBe c.head
  }

  test("should start again at a later head when an expiry pass raced its creation") {
    val (base, c0, t, _) = setup()
    var raced            = false
    // An expiry pass that read the subscriptions just before the creator put its record
    val storage =
      new MemoryLogStorage:
        override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean =
          if path.startsWith("subscriptions/") && !raced then
            raced = true
            val c = LogCatalog.open(this)
            replace(this, c, t, "t9")
            c.expire(keepLast, now = soon)
          super.putIfAbsent(path, bytes)
    base.list("", limit = Int.MaxValue).foreach(p => storage.put(p, base.read(p).get))
    val c       = LogCatalog.open(storage)
    val created = LogSubscriptions.create(c, "etl", Seq(t))
    raced shouldBe true
    // The pass's floor passed the first head, so the creator started again at the new head
    created.version shouldBe c.head
    c.floor.of(t) shouldBe c.head
    LogSubscriptions.latest(storage, "subscriptions/main/", "etl").map(_._1) shouldBe Some(2L)
    // Its tagged retention record orders it before every later pass
    replace(storage, c, t, "t10")
    c.expire(keepLast, now = soon)
    c.floor.of(t) shouldBe created.version
  }

  test("should drop a subscription whose creation failed before it was ordered against expiry") {
    val (base, _, t, _) = setup()
    var failing         = true
    val storage         =
      new MemoryLogStorage:
        override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean =
          if failing && path.startsWith("retention/") then
            throw java.io.IOException("lost connection")
          super.putIfAbsent(path, bytes)
    base.list("", limit = Int.MaxValue).foreach(p => storage.put(p, base.read(p).get))
    val c = LogCatalog.open(storage)
    intercept[java.io.IOException](LogSubscriptions.create(c, "etl", Seq(t)))
    LogSubscriptions.latest(storage, "subscriptions/main/", "etl").map(_._2.state) shouldBe
      Some(SubscriptionState.dropped)
    failing = false
    LogSubscriptions.create(c, "etl", Seq(t)).isLive shouldBe true
  }

  test("should collect superseded and dropped records after the grace period") {
    val (storage, c, t, _) = setup()
    LogSubscriptions.create(c, "etl", Seq(t))
    replace(storage, c, t, "t4")
    LogSubscriptions.advance(c, "etl", c.head)
    LogSubscriptions.create(c, "old", Nil)
    LogSubscriptions.drop(c, "old")
    // Within the grace period nothing goes
    c.removeOrphans(now = System.currentTimeMillis())
    storage.list("subscriptions/").size shouldBe 4
    c.removeOrphans(now = System.currentTimeMillis() + 2 * grace)
    storage.list("subscriptions/") shouldBe Seq("subscriptions/main/etl/00000000000000000002.json")
    LogSubscriptions.live(c, "etl")._2.version shouldBe c.head
  }

  test("should follow a subscription created again after its records were collected") {
    val (storage, c, t, u) = setup()
    LogSubscriptions.create(c, "etl", Seq(t))
    val folder = LogSubscriptions.folderOf(c.branchId)
    val known  = LogSubscriptions.latest(storage, folder, "etl")
    LogSubscriptions.drop(c, "etl")
    c.removeOrphans(now = System.currentTimeMillis() + 2 * grace)
    LogSubscriptions.create(c, "etl", Seq(u))
    LogSubscriptions.latest(storage, folder, "etl", known).map(_._2.tables) shouldBe Some(Seq(u))
  }

  test("should keep the versions an incremental model recorded until it lags past max_lag") {
    val (storage, c, t, u) = setup()
    val base               = c.head
    committed(c.commit(Seq(CreateTable("m", cols))))
    val m     = c.latest.tableId("m").get
    val state = IncrementalState(
      "f",
      IncrementalState.RulesVersion,
      base,
      // A source in another database (with its own base) doesn't pin this one
      List(SourceState("t", t.toString, 1, base), SourceState("x.u", u.toString, 1, base, Some(1))),
      System.currentTimeMillis()
    )
    committed(c.commit(Seq(SetProperties(m, state.properties))))
    for i <- 4 to 6 do
      replace(storage, c, t, s"t${i}")
      replace(storage, c, u, s"u${i}")
    c.expire(keepLast, now = soon)
    c.floor.of(t) shouldBe base
    c.floor.of(u) shouldBe c.head
    CatalogExpiry.checkRetained(c, Some(t), base, "t")
    LogId.parse(t.toString) shouldBe Some(t)
    // Past max_lag, the model stops pinning without a stale record; its next build rebuilds.
    // The pass commits a horizon after the head it covered
    val last = c.head
    c.expire(keepLast, now = soon + LogSubscriptions.DefaultMaxLagMillis + day)
    c.floor.of(t) shouldBe last
    storage.list("subscriptions/") shouldBe Nil
  }

  test("should start a model's lag after the build's own write to a source") {
    val (storage, c, t, _) = setup(1)
    val base               = c.head
    // The build wrote t at base + 1, then committed the model with its state
    val written = replace(storage, c, t, "t-built")
    committed(c.commit(Seq(CreateTable("m", cols))))
    val m     = c.latest.tableId("m").get
    val state = IncrementalState(
      "f",
      IncrementalState.RulesVersion,
      base,
      List(SourceState("t", t.toString, 1, written)),
      0L
    )
    committed(c.commit(Seq(SetProperties(m, state.properties))))
    // Long after the build, t hasn't changed since its write: no lag, so the pin holds there
    val pins = LogSubscriptions.modelPins(c, c.head, System.currentTimeMillis() + 30 * day)
    pins.map(p => (p.tables, p.version)) shouldBe Seq((Seq(t), written))
  }

  test("should follow a model's source from the version its build read") {
    val (storage, c, t, u) = setup()
    val name               = LogSubscriptions.modelName("01ABC", LogId(5, 0, 0), t)
    name shouldBe s"model-01abc-5.0.0-${t}"
    expectCode(StatusCode.INVALID_ARGUMENT)(LogSubscriptions.create(c, name, Seq(t)))
    val read = c.head - 1
    LogSubscriptions.follow(c, name, t, read).version shouldBe read
    // Expiry keeps the version the build read
    c.expire(keepLast, now = soon)
    CatalogExpiry.checkRetained(c, Some(t), read, "t")
    // Moves forward by advancing, and starts over when it follows another table or turned stale
    val head = replace(storage, c, t, "t9")
    LogSubscriptions.follow(c, name, t, head).version shouldBe head
    LogSubscriptions.all(storage, LogSubscriptions.folderOf(c.branchId)).map(_._1) shouldBe Seq(2L)
    LogSubscriptions.follow(c, name, u, head).tables shouldBe Seq(u)
    LogSubscriptions.of(c).map(s => (s.name, s.tables)) shouldBe Seq(name -> Seq(u))
    // A version past the head is capped at the head
    LogSubscriptions.follow(c, name, u, head + 10).version shouldBe head
  }

  test("should start a model's subscription at the floor when expiry passed the version read") {
    val (_, c, t, _) = setup()
    val read         = c.head - 2
    c.expire(keepLast, now = soon)
    val name = LogSubscriptions.modelName("db", LogId(5, 0, 0), t)
    val s    = LogSubscriptions.follow(c, name, t, read)
    s.version shouldBe c.retention.floorOf(c.branchId).of(t)
    (s.version > read) shouldBe true
    // A cursor ahead of the version read stays
    LogSubscriptions.follow(c, name, t, read).version shouldBe s.version
  }

end LogSubscriptionsTest
