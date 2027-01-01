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
package wvlet.lang.engine.distributed

import wvlet.lang.api.v1.query.ResourceUsage
import wvlet.lang.engine.exec.WireInput
import wvlet.lang.engine.catalog.ObjectDatabase
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.StoreAccess
import wvlet.lang.engine.catalog.lstore.ColumnStats
import wvlet.lang.engine.runtime.Column
import wvlet.lang.engine.runtime.ColumnId
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.lstore.LogValue
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.vector.*
import wvlet.uni.cloud.iceberg.IcebergColumnMetrics
import wvlet.uni.cloud.iceberg.IcebergDataFile
import wvlet.uni.test.UniTest

/** [[ClusterWire]] messages read back as written */
class ClusterWireTest extends UniTest:
  private def roundTrip[A](
      write: (java.io.DataOutputStream, A) => Unit,
      read: WireInput.Message => A
  )(a: A): A = ClusterWire.read(ClusterWire.write(write(_, a)))(read)

  private val leaf = RuntimePlan.Values(
    IndexedSeq(Column(ColumnId(0), "k", PType.Int64)),
    Batch(Array(LongVec(PType.Int64, Array(1L), null)), 1)
  )

  test("should keep what a task used, and which numbers are unknown") {
    Seq(
      ResourceUsage(Some(1L), Some(0L), Some(3L), Some(4L), Some(5L)),
      ResourceUsage(cpuNanos = Some(7L)),
      ResourceUsage.unknown
    ).foreach(u =>
      ClusterWire.read(ClusterWire.write(ClusterWire.writeUsage(_, u)))(
        ClusterWire.readUsage
      ) shouldBe u
    )
  }

  test("should send a task lease") {
    val l = TaskLease(
      AttemptId("q1", 2, 3, 1),
      Array[Byte](1, 2, 3),
      LocalObjects.none,
      4,
      ExchangePartitioning.Hash(IndexedSeq(0, 2), 16),
      Map(0 -> IndexedSeq((0, 1), (2, 1), (1, 5)), 1 -> IndexedSeq((0, 0))),
      Some(IndexedSeq(Set("3.0", "3.1"), Set.empty)),
      ExchangeDurability.None,
      256,
      Some(1000)
    )
    val r = roundTrip(ClusterWire.writeLease, ClusterWire.readLease)(l)
    r.copy(fragment = l.fragment) shouldBe l
    r.fragment.toSeq shouldBe l.fragment.toSeq
    roundTrip(ClusterWire.writeLease, ClusterWire.readLease)(
      l.copy(output = ExchangePartitioning.Gather, chunkRows = None)
    ).chunkRows shouldBe None
    // A consumer stage waiting at a re-planning barrier: the readers come later
    roundTrip(ClusterWire.writeLease, ClusterWire.readLease)(l.copy(readers = None))
      .readers shouldBe None
    // A join filter's build reports the keys of an output column
    roundTrip(ClusterWire.writeLease, ClusterWire.readLease)(l.copy(keyColumns = IndexedSeq(2, 0)))
      .keyColumns shouldBe IndexedSeq(2, 0)
    roundTrip(ClusterWire.writeLease, ClusterWire.readLease)(l.copy(keyBloomWords = 1024))
      .keyBloomWords shouldBe 1024
    roundTrip(ClusterWire.writeLease, ClusterWire.readLease)(l.copy(inputsCommitted = true))
      .inputsCommitted shouldBe true
    // The task writes files, with columns cast to the target's types
    val write = TaskWrite(
      "w-3-7-",
      WriteSink(
        "/shared/.t.w/attempts",
        Schema(
          IndexedSeq(
            Field("id", PType.Int64),
            Field("amount", PType.Decimal(12, 2)),
            Field("tags", PType.ListT(PType.Str), List("t"), variant = true, narrow = Some("x"))
          )
        ),
        IndexedSeq(2, 0, 1),
        Some("zstd")
      )
    )
    roundTrip(ClusterWire.writeLease, ClusterWire.readLease)(l.copy(write = Some(write)))
      .write shouldBe Some(write)
    val s3    = StoreAccess(S3Settings(Some("eu-west-1"), None, pathStyle = true), Some("etl"))
    val table = write.copy(sink =
      write
        .sink
        .copy(database =
          Some(
            DatabaseSink(
              "s3://b/db",
              Some(ObjectDatabase("s3://b/db", s3)),
              IndexedSeq(4, 1, 2),
              9L
            )
          )
        )
    )
    roundTrip(ClusterWire.writeLease, ClusterWire.readLease)(l.copy(write = Some(table)))
      .write shouldBe Some(table)
    val iceberg = write.copy(sink =
      write.sink.copy(iceberg = Some(IcebergSink("/shared/t", "data/.w", IndexedSeq(4, 1, 2), 9L)))
    )
    roundTrip(ClusterWire.writeLease, ClusterWire.readLease)(l.copy(write = Some(iceberg)))
      .write shouldBe Some(iceberg)
    val remote = write.copy(sink =
      write
        .sink
        .copy(iceberg =
          Some(
            IcebergSink(
              "s3://b/t",
              "data/w",
              IndexedSeq(1),
              9L,
              Some(ObjectDatabase("s3://b/t", s3))
            )
          )
        )
    )
    roundTrip(ClusterWire.writeLease, ClusterWire.readLease)(l.copy(write = Some(remote)))
      .write shouldBe Some(remote)
  }

  test("should send the files of a write task") {
    val files = Seq(WrittenFile("/shared/w-0-1-0.parquet", 10L, 1L << 33))
    roundTrip(ClusterWire.writeFiles, ClusterWire.readFiles)(files) shouldBe files
    val ofTable = files.map(
      _.copy(
        stats = Seq(
          ColumnStats(1, LogValue.LongValue(3L), LogValue.LongValue(9L), 0L),
          ColumnStats(2, LogValue.StringValue("a"), LogValue.NullValue, 4L)
        ),
        checksum = Some(77L)
      )
    )
    roundTrip(ClusterWire.writeFiles, ClusterWire.readFiles)(ofTable) shouldBe ofTable
    val withFooter = files.map(_.copy(footer = Some(Array[Byte](1, 2))))
    roundTrip(ClusterWire.writeFiles, ClusterWire.readFiles)(withFooter)
      .flatMap(_.footer)
      .map(_.toSeq) shouldBe Seq(Seq[Byte](1, 2))

    val metrics = IcebergColumnMetrics(3, 100L, 10L, Some(2L), Some(Array[Byte](-1, 0)), None)
    val file    = IcebergDataFile(files.head.path, 10L, 1L << 33, Seq(4L, 90L), Seq(metrics))
    val read    =
      roundTrip(ClusterWire.writeFiles, ClusterWire.readFiles)(
        files.map(_.copy(iceberg = Some(file)))
      ).head.iceberg.get
    read.copy(columns = Nil) shouldBe file.copy(columns = Nil)
    val m = read.columns.head
    m.copy(lower = None) shouldBe metrics.copy(lower = None)
    m.lower.get.toSeq shouldBe metrics.lower.get.toSeq
  }

  test("should send a worker's registration") {
    val r = WorkerRegistration(WorkerInfo("w1", "http://h:1"), slots = 3, threads = 8, build = "x")
    roundTrip(ClusterWire.writeRegistration, ClusterWire.readRegistration)(r) shouldBe r
    val s3 = S3Settings
      .default
      .withRegion("r1")
      .withEndpoint("http://h:2")
      .withPathStyle(true)
      .withResolved(true)
    val joined = r.withExchange(ObjectDatabase("s3://b/exchange", StoreAccess(s3, Some("p"))))
    roundTrip(ClusterWire.writeRegistration, ClusterWire.readRegistration)(joined) shouldBe joined
  }

  test("should send locations, heartbeats, statistics, and errors") {
    val locs = Seq(
      ProducerLocation.At(WorkerInfo("w1", "http://h:1"), 2),
      ProducerLocation.Wait,
      ProducerLocation.Stopped("lost", retry = true),
      ProducerLocation.Stored(65537)
    )
    locs.foreach(l => roundTrip(ClusterWire.writeLocation, ClusterWire.readLocation)(l) shouldBe l)
    val hb = HeartbeatReply(Set("q1", "q2"), known = false)
    roundTrip(ClusterWire.writeHeartbeat, ClusterWire.readHeartbeat)(hb) shouldBe hb
    // Readers decided after their attempts were leased
    val withReaders = HeartbeatReply(
      Set.empty,
      readers = Map(
        AttemptId("q1", 0, 1, 1) -> IndexedSeq(Set("2.0"), Set("2.0", "2.1")),
        AttemptId("q1", 1, 0, 2) -> IndexedSeq(Set.empty)
      )
    )
    roundTrip(ClusterWire.writeHeartbeat, ClusterWire.readHeartbeat)(withReaders) shouldBe
      withReaders
    val stats = IndexedSeq(BucketStats(0, 1, 2, 3), BucketStats(1, 4, 5, 6))
    roundTrip(ClusterWire.writeStats, ClusterWire.readStats)(stats) shouldBe stats
    // Bloom filters with few words set (sent by index) and with most set
    val sparse = KeyBloom.empty(1024)
    (1 to 10).foreach(sparse.add(_))
    val dense = KeyBloom(Array.fill(1024)(5L))
    Seq(
      None,
      Some(KeyStats(1, 9, Some(IndexedSeq(1L, 5L, 9L)))),
      Some(KeyStats(-3, 7, None)),
      Some(KeyStats(1, 10, None, Some(sparse))),
      Some(KeyStats(1, 10, None, Some(dense)))
    ).foreach(k => roundTrip(ClusterWire.writeKeys(_, _), ClusterWire.readKeys)(k) shouldBe k)
    val byColumn = Map(0 -> KeyStats(-3, 7, None), 2 -> KeyStats(1, 10, None, Some(sparse)))
    Seq(Map.empty[Int, KeyStats], byColumn).foreach(k =>
      for packed <- Seq(false, true) do
        // A filter sent packed stays so
        roundTrip(ClusterWire.writeKeyColumns(_, _, packed), ClusterWire.readKeyColumns)(k).map {
          (c, r) =>
            val b = r
              .packed
              .map { p =>
                val b = KeyBloom.empty(p.words)
                p.addTo(b)
                b
              }
            c -> r.copy(bloom = r.bloom.orElse(b), packed = None)
        } shouldBe k
    )
    val e =
      roundTrip(ClusterWire.writeError, ClusterWire.readError)(
        StatusCode.SYNTAX_ERROR.newException("too big")
      )
    e.statusCode shouldBe StatusCode.SYNTAX_ERROR
    e.getMessage shouldContain "too big"
  }

  test("should keep each part of a journaled plan") {
    // Each stage has another flag set, so that no two flags are alike
    val stages = IndexedSeq(
      QueryStage(0, leaf, ExchangePartitioning.Broadcast, 1, IndexedSeq.empty, replayable = true),
      QueryStage(
        1,
        leaf,
        ExchangePartitioning.Hash(IndexedSeq(0), 8),
        3,
        IndexedSeq(StageInput(0, ExchangeMode.Broadcast)),
        replayable = false,
        broadcastCandidate = true
      ),
      QueryStage(
        2,
        leaf,
        ExchangePartitioning.Gather,
        2,
        IndexedSeq(StageInput(1, ExchangeMode.Hash), StageInput(0, ExchangeMode.Broadcast)),
        replayable = false,
        verifyBroadcast = true
      )
    )
    val plan = ClusterPlan(
      StagePlan(stages),
      stages.map(s => FragmentCodec.encode(s.plan)),
      LocalObjects.table(),
      Map.empty
    )
    val read = roundTrip(ClusterWire.writePlan, ClusterWire.readPlan)(plan)
    read.stages.stages.map(_.copy(plan = leaf)) shouldBe stages
    read.stages.stages.map(s => FragmentCodec.encode(s.plan).toSeq) shouldBe
      plan.fragments.map(_.toSeq)
    read.fragments.map(_.toSeq) shouldBe plan.fragments.map(_.toSeq)
  }

  test("should send loads, releases, numbers, a task's files, and durable leases") {
    val load = WorkerLoad(1, 2, 3, 4, Map("q1" -> 5L))
    roundTrip(ClusterWire.writeLoad, ClusterWire.readLoad)(load) shouldBe load
    val released = HeartbeatReply(Set.empty, released = true)
    roundTrip(ClusterWire.writeHeartbeat, ClusterWire.readHeartbeat)(released) shouldBe released
    val ints = IndexedSeq(3, -1, 0)
    roundTrip[IndexedSeq[Int]](ClusterWire.writeInts, ClusterWire.readInts)(ints) shouldBe ints
    val files = TaskFiles("w-3-7-", Seq(WrittenFile("/shared/w-3-7-0.parquet", 10L, 1L << 33)))
    roundTrip(ClusterWire.writeTaskFiles, ClusterWire.readTaskFiles)(files) shouldBe files
    roundTrip(ClusterWire.writeFetch, ClusterWire.readFetch)(FetchResult.UnknownAttempt) shouldBe
      FetchResult.UnknownAttempt
    ExchangeDurability
      .values
      .foreach { d =>
        val lease = TaskLease(
          AttemptId("q1", 0, 0, 1),
          Array[Byte](1),
          LocalObjects.none,
          1,
          ExchangePartitioning.Gather,
          Map.empty,
          None,
          d,
          256,
          None
        )
        roundTrip(ClusterWire.writeLease, ClusterWire.readLease)(lease).durability shouldBe d
      }
  }

  test("should send pages as checked bytes") {
    val b    = Batch(Array(LongVec(PType.Int64, Array(1L, 2L, 3L), null)), 3)
    val page = ExchangePage.encode(PageKey("q1", 0, 1, 2, 5), b)
    roundTrip(ClusterWire.writeFetch, ClusterWire.readFetch)(
      FetchResult.Pages(IndexedSeq(page), 6, finished = true)
    ) match
      case FetchResult.Pages(IndexedSeq(p), 6, true) =>
        p.key shouldBe page.key
        p.bytes.toSeq shouldBe page.bytes.toSeq
      case other =>
        fail(s"Unexpected ${other}")
    roundTrip(ClusterWire.writeFetch, ClusterWire.readFetch)(FetchResult.Gone) shouldBe
      FetchResult.Gone
  }

  test("should reject a message of another version") {
    val bytes = ClusterWire.write(_.writeUTF("x"))
    bytes(3) = 99
    intercept[WvletLangException] {
      ClusterWire.read(bytes)(_.readUTF())
    }.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
  }

end ClusterWireTest
