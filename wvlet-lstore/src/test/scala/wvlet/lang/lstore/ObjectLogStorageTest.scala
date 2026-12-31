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
package wvlet.lang.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.lstore.CommitResult.*
import wvlet.lang.lstore.KeyValueLog.*
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.cloud.storage.StorageException
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

import java.io.IOException

/** The storage contract over an object store */
class ObjectLogStorageContractTest extends MemoryLogStorageTest:
  override protected def newStorage(): LogStorage = ObjectLogStorage(
    MemoryObjectStore(),
    "s3://bucket/dbs/prod"
  )

/** The commit protocol, replay, and races over an object store */
class ObjectLogStoreModelTest extends LogStoreModelTest:
  override protected def newStorage(): LogStorage = ObjectLogStorage(
    MemoryObjectStore(),
    "gs://bucket/db"
  )

class ObjectLogStorageTest extends UniTest:
  private def timeout(): Nothing = throw IOException("read timed out")

  private def unavailable(): Nothing =
    throw StorageException("ServiceUnavailable", "503 Service Unavailable", Some(503))

  test("should keep a database's paths under its prefix only") {
    val store = MemoryObjectStore()
    val db    = ObjectLogStorage(store, "s3://bucket/dbs/prod/")
    val db2   = ObjectLogStorage(store, "s3://bucket/dbs/prod2")
    db.putIfAbsent("log/1", Array[Byte](1)) shouldBe true
    db2.putIfAbsent("log/1", Array[Byte](2)) shouldBe true
    db.list("") shouldBe Seq("log/1")
    db2.read("log/1").map(_.toSeq) shouldBe Some(Seq[Byte](2))
    store.keys shouldBe Seq("s3://bucket/dbs/prod/log/1", "s3://bucket/dbs/prod2/log/1")
    db.rootUri.toString shouldBe "s3://bucket/dbs/prod"
  }

  test("should use the whole bucket when the URI has no key") {
    val store = MemoryObjectStore()
    val db    = ObjectLogStorage(store, "az://container")
    db.put("catalog.json", Array[Byte](1))
    store.keys shouldBe Seq("az://container/catalog.json")
    db.list("") shouldBe Seq("catalog.json")
  }

  test("should skip listed names the format never writes") {
    val store = MemoryObjectStore()
    val db    = ObjectLogStorage(store, "s3://bucket/db")
    db.put("data/t/a.parquet", Array[Byte](1))
    store.put(ObjectUri.parse("s3://bucket/db/data//b.parquet"), Array[Byte](1))
    store.put(ObjectUri.parse("s3://bucket/db/data/.hidden"), Array[Byte](1))
    db.list("data/") shouldBe Seq("data/t/a.parquet")
  }

  test("should take sizes and times from one listing") {
    val now   = 1_765_000_000_123L
    val store = MemoryObjectStore(clock = () => now)
    val db    = ObjectLogStorage(store, "s3://bucket/db")
    db.put("data/t/a.parquet", Array.fill[Byte](10)(1))
    db.put("data/t/b.parquet", Array.fill[Byte](3)(1))
    store.resetRequests()
    db.listInfo("data/") shouldBe
      Seq(
        "data/t/a.parquet" -> Some(LogFileInfo(10, now)),
        "data/t/b.parquet" -> Some(LogFileInfo(3, now))
      )
    store.requests shouldBe Map("list" -> 1L)
    store.resetRequests()
    db.listInfoWhere("data/")((p, i) => p.contains("/b") && i.exists(_.modifiedMillis == now))
      .shouldBe(Seq("data/t/b.parquet" -> Some(LogFileInfo(3, now))))
    store.requests shouldBe Map("list" -> 1L)
    // HEAD answers have whole seconds
    db.info("data/t/a.parquet") shouldBe Some(LogFileInfo(10, now - 123))
    db.info("data/t/c.parquet") shouldBe None
  }

  test("should delete many paths with one request each, and ignore missing ones") {
    val store = MemoryObjectStore()
    val db    = ObjectLogStorage(store, "s3://bucket/db")
    (1 to 5).foreach(i => db.put(s"data/t/${i}.parquet", Array[Byte](1)))
    store.resetRequests()
    db.deleteAll((1 to 6).map(i => s"data/t/${i}.parquet"))
    store.requests shouldBe Map("delete" -> 6L)
    db.list("data/") shouldBe Seq.empty
  }

  test("should parse the times stores send") {
    ObjectLogStorage.parseTime("1970-01-01T00:00:00Z") shouldBe Some(0L)
    ObjectLogStorage.parseTime("2026-12-05T10:11:12.345Z") shouldBe Some(1796465472345L)
    ObjectLogStorage.parseTime("2026-12-05T10:11:12.3+00:00") shouldBe Some(1796465472300L)
    ObjectLogStorage.parseTime("Sat, 05 Dec 2026 10:11:12 GMT") shouldBe Some(1796465472000L)
    ObjectLogStorage.parseTime("2000-02-29T23:59:59Z") shouldBe Some(951868799000L)
    ObjectLogStorage.parseTime("2026-12-05T10:11:12+09:00") shouldBe None
    ObjectLogStorage.parseTime("yesterday") shouldBe None
    for t <- Seq(0L, 951868799000L, 1796465472345L, 4102444800999L) do
      ObjectLogStorage.parseTime(MemoryObjectStore.iso(t)) shouldBe Some(t)
      ObjectLogStorage.parseTime(MemoryObjectStore.rfc1123(t)) shouldBe Some(t - t % 1000)
  }

  test("should report transient errors as I/O errors and refusals as errors") {
    val store = MemoryObjectStore()
    val db    = ObjectLogStorage(store, "s3://bucket/db")
    for fault <- Seq[() => Nothing](() => timeout(), () => unavailable()) do
      store.beforeRequest = (_, _) => fault()
      intercept[IOException](db.read("log/1"))
      intercept[IOException](db.putIfAbsent("log/1", Array[Byte](1)))
      intercept[IOException](db.list("log/"))
    store.beforeRequest =
      (_, _) => throw StorageException("AccessDenied", "403 Access Denied", Some(403))
    intercept[WvletLangException](db.read("log/1")).statusCode shouldBe StatusCode.PERMISSION_DENIED
    store.beforeRequest =
      (_, _) => throw StorageException("NoSuchBucket", "404 No Such Bucket", Some(404))
    // A missing bucket is not a missing object to a list
    intercept[WvletLangException](db.list("log/")).statusCode shouldBe StatusCode.UNEXPECTED_STATE
  }

  test("should commit once when a log put landed but its answer was lost") {
    val store = MemoryObjectStore()
    val db    = ObjectLogStorage(store, "s3://bucket/db")
    var lose  = 1
    store.afterWrite =
      (call, uri) =>
        if call == "putIfAbsent" && lose > 0 then
          lose -= 1
          timeout()
    val n = Node(db)
    n.committer.submit(tx("t1", Seq(put("x", 1)))) shouldBe Committed(1)
    n.committer.submit(tx("t2", Seq(put("x", 2)))) shouldBe Committed(2)
    readLog(db).map(_._2.transactions.map(_.txId)) shouldBe Seq(Seq("t1"), Seq("t2"))
  }

  test("should report its own put when the answer was lost") {
    val store = MemoryObjectStore()
    val db    = ObjectLogStorage(store, "s3://bucket/db")
    var lose  = 1
    store.afterWrite =
      (call, _) =>
        if call == "putIfAbsent" && lose > 0 then
          lose -= 1
          timeout()
    db.putOwnIfAbsent("segments/1-a.seg", Array[Byte](1, 2)) shouldBe true
    // Another writer's object
    db.putOwnIfAbsent("segments/1-a.seg", Array[Byte](3)) shouldBe false
    db.read("segments/1-a.seg").map(_.toSeq) shouldBe Some(Seq[Byte](1, 2))
  }

  test("should propagate the I/O error once the tries run out") {
    val store = MemoryObjectStore()
    val db    = ObjectLogStorage(store, "s3://bucket/db")
    store.beforeRequest = (_, _) => timeout()
    intercept[IOException](db.putOwnIfAbsent("segments/1-a.seg", Array[Byte](1), tries = 2))
    store.requests.getOrElse("putIfAbsent", 0L) shouldBe 2L
  }

  test("should wait a growing jitter between tries the store throttles, and none after a timeout") {
    val store = MemoryObjectStore()
    val db    = ObjectLogStorage(store, "s3://bucket/db")
    var fail  = 3
    store.beforeRequest =
      (call, _) =>
        if call == "putIfAbsent" && fail > 0 then
          fail -= 1
          if fail == 0 then
            timeout()
          else
            throw StorageException("SlowDown", "503 Slow Down", Some(503))
    val waits = Seq.newBuilder[Long]
    db.putOwnIfAbsent("segments/1-a.seg", Array[Byte](1), tries = 4, wait = waits += _) shouldBe
      true
    val waited = waits.result()
    waited.size shouldBe 2
    waited(0) < LogStorage.ThrottleBackoffMillis shouldBe true
    waited(1) < 2 * LogStorage.ThrottleBackoffMillis shouldBe true
    // Throttled tries don't use up `tries`: the wait grows to its longest bound before it fails
    val longer = Seq.newBuilder[Long]
    store.beforeRequest = (_, _) => throw StorageException("Throttling", "429", Some(429))
    intercept[LogThrottledException] {
      db.putOwnIfAbsent("segments/2-a.seg", Array[Byte](1), tries = 2, wait = longer += _)
    }
    longer.result().size shouldBe LogStorage.ThrottledTries
    // A throttle the store wraps without a status is still one
    ObjectLogStorage.isThrottled(
      StorageException("Error", "wrapped", None, StorageException("SlowDown", "503", Some(503)))
    ) shouldBe true
  }

  test("should create a branch once when its put landed but the answer was lost") {
    val store = MemoryObjectStore()
    val db    = ObjectLogStorage(store, "s3://bucket/db")
    var lose  = 1
    store.afterWrite =
      (call, uri) =>
        if call == "putIfAbsent" && uri.key.endsWith("branch.json") && lose > 0 then
          lose -= 1
          timeout()
    val b = LogBranches.create(db, "dev", LogBranches.Main, 0)
    LogBranches.read(db, "dev") shouldBe Some(b)
    intercept[WvletLangException](LogBranches.create(db, "dev", LogBranches.Main, 0))
      .getMessage shouldContain "exists already"
  }

  test("should time a new branch by the clock that times commits") {
    val db  = MemoryLogStorage()
    val now = 1764547200000L
    val ids = Seq("a", "b").map(n => LogBranches.create(db, n, LogBranches.Main, 0, now).id)
    ids.map(ULID(_).epochMillis) shouldBe Seq(now, now)
    ids.distinct.size shouldBe 2
  }

  test("should put the same bytes at the same seq when a failed put did not land") {
    val store = MemoryObjectStore()
    val db    = ObjectLogStorage(store, "s3://bucket/db")
    var fail  = 2
    store.beforeRequest =
      (call, _) =>
        if call == "putIfAbsent" && fail > 0 then
          fail -= 1
          unavailable()
    val n = Node(db)
    n.committer.submit(tx("t1", Seq(put("x", 1)))) shouldBe Committed(1)
    readLog(db).map(_._2.transactions.map(_.txId)) shouldBe Seq(Seq("t1"))
  }

  test("should report unknown with the transaction id after the tries run out") {
    val store = MemoryObjectStore()
    val db    = ObjectLogStorage(store, "s3://bucket/db")
    var down  = false
    var lose  = true
    // The put lands, then the store stops answering before the read-back
    store.beforeRequest =
      (_, _) =>
        if down then
          timeout()
    store.afterWrite =
      (call, _) =>
        if call == "putIfAbsent" && lose then
          lose = false
          down = true
          timeout()
    val n = Node(db)
    n.committer.submit(tx("t1", Seq(put("x", 1)))) shouldBe Unknown("t1")
    n.committer.stoppedBy shouldBe None
    down = false
    readLog(db).map(_._2.transactions.map(_.txId)) shouldBe Seq(Seq("t1"))
    // Committed exactly once: the next transaction takes the next seq
    n.committer.submit(tx("t2", Seq(put("x", 2)))) shouldBe Committed(2)
  }

  test("should stop the committer when the store refuses access") {
    val store = MemoryObjectStore()
    val db    = ObjectLogStorage(store, "s3://bucket/db")
    store.beforeRequest =
      (call, _) =>
        if call == "putIfAbsent" then
          throw StorageException("AccessDenied", "403 Access Denied", Some(403))
    val n = Node(db)
    n.committer.submit(tx("t1", Seq(put("x", 1)))) shouldBe Unknown("t1", n.committer.stoppedBy)
    n.committer
      .stoppedBy
      .collect { case e: WvletLangException =>
        e.statusCode
      } shouldBe Some(StatusCode.PERMISSION_DENIED)
  }

  test("should land at most once under random faults over an object store") {
    for seed <- 1 to 5 do
      val db     = ObjectLogStorage(MemoryObjectStore(), "s3://bucket/db")
      val faulty = FaultyLogStorage(db, FaultPlan.random(seed, writeRate = 0.3))
      val n      = Node(faulty)
      val txs    = (1 to 40).map(i => tx(s"t${i}", Seq(put(s"k${i % 5}", i.toLong))))
      val res    = txs.map(t => t -> n.committer.submit(t))
      faulty.releaseHeld()
      val placed = readLog(db).flatMap((seq, b) => b.transactions.map(_.txId -> seq))
      placed.map(_._1).distinct.size shouldBe placed.size
      val seqOf = placed.toMap
      for (t, r) <- res do
        r match
          case Committed(seq) =>
            seqOf.get(t.txId) shouldBe Some(seq)
          case Unknown(_, _) =>
            ()
          case Conflict(why) =>
            fail(s"${t.txId} has no condition, but conflicted: ${why}")
      res.count(_._2.isInstanceOf[Committed]) > 30 shouldBe true
  }

end ObjectLogStorageTest
