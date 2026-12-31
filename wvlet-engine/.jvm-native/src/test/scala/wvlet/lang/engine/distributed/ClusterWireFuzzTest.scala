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

import wvlet.lang.engine.ReaderFuzzTest
import wvlet.lang.engine.catalog.ObjectDatabase
import wvlet.lang.engine.catalog.FileVersion
import wvlet.lang.engine.catalog.LocalVersions
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.catalog.StoreAccess
import wvlet.lang.engine.catalog.lstore.ColumnStats
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.exec.SpillBlocks
import wvlet.lang.engine.exec.SpillValues
import wvlet.lang.engine.exec.WireInput
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.runtime.*
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LogValue
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.cloud.iceberg.IcebergColumnMetrics
import wvlet.uni.cloud.iceberg.IcebergDataFile

import java.io.DataOutputStream
import java.nio.ByteBuffer

/** What the processes of a cluster send to each other */
class ClusterWireFuzzTest extends ReaderFuzzTest:

  private val readers = IndexedSeq[WireInput.Message => Any](
    ClusterWire.readLease,
    ClusterWire.readFiles,
    ClusterWire.readRegistration,
    ClusterWire.readLoad,
    ClusterWire.readHeartbeat,
    ClusterWire.readStats,
    ClusterWire.readKeyColumns,
    ClusterWire.readLocation,
    ClusterWire.readError,
    ClusterWire.readFetch,
    ClusterWire.readInts,
    ClusterCoordinator.readAssignment
  )

  // The number of the reader, then the message
  private def message(reader: Int)(write: DataOutputStream => Unit): Array[Byte] =
    reader.toByte +: ClusterWire.write(write)

  private val schema = Schema(
    IndexedSeq(
      Field("id", PType.Int64),
      Field("name", PType.Str),
      Field("price", PType.Decimal(30, 2)),
      Field("tags", PType.ListT(PType.Str)),
      Field("raw", PType.BinaryT),
      Field("ok", PType.Bool),
      Field("day", PType.Date),
      Field("x", PType.Float64),
      Field("nothing", PType.Null),
      Field("wait", PType.IntervalT)
    )
  )

  // The types that a plan fragment can hold
  private val sinkSchema = Schema(
    schema.fields.filter(f => f.ptype != PType.BinaryT && f.ptype != PType.Null)
  )

  private val rows = Batch(
    Array(
      Vec.fromValues(PType.Int64, Seq(1L, null, 3L)),
      Vec.fromValues(PType.Str, Seq("a", "\u3042", null)),
      Vec.fromValues(PType.Decimal(30, 2), Seq(java.math.BigDecimal("1.50"), null, null)),
      Vec.fromValues(PType.ListT(PType.Str), Seq(List("a", "b"), Nil, null)),
      Vec.fromValues(PType.BinaryT, Seq(Blob.wrap(Array[Byte](1, 2)), null, null)),
      Vec.fromValues(PType.Bool, Seq(true, false, null)),
      Vec.fromValues(PType.Date, Seq(1, 2, null)),
      Vec.fromValues(PType.Float64, Seq(1.5, 2.5, null)),
      Vec.nullVec(PType.Null, 3),
      Vec.fromValues(PType.IntervalT, Seq(Interval(1, 2, 3L), null, null))
    ),
    3
  )

  private val page = ExchangePage.encode(PageKey("q1", 0, 1, 2, 3L), rows)

  private val s3     = StoreAccess(S3Settings(Some("r1"), None, pathStyle = true), Some("p"))
  private val folder = ObjectDatabase("s3://b/db", s3)
  private val sink   = WriteSink("/t", sinkSchema, IndexedSeq(1, 0), Some("zstd"))
  private val lease  = TaskLease(
    AttemptId("q1", 2, 3, 1),
    Array[Byte](1, 2, 3),
    LocalObjects.none,
    4,
    ExchangePartitioning.Hash(IndexedSeq(0, 2), 16),
    Map(0 -> IndexedSeq((0, 1), (2, 1))),
    Some(IndexedSeq(Set("3.0", "3.1"), Set.empty)),
    ExchangeDurability.None,
    256,
    Some(1000),
    write = Some(TaskWrite("w-", sink))
  )

  private val file = WrittenFile(
    "/t/w-0.parquet",
    10,
    100,
    stats = Seq(ColumnStats(1, LogValue.LongValue(3), LogValue.StringValue("b"), 0)),
    iceberg = Some(
      IcebergDataFile(
        "/t/w-0.parquet",
        10,
        100,
        Seq(4L),
        Seq(IcebergColumnMetrics(3, 100, 10, Some(2), Some(Array[Byte](1)), None))
      )
    )
  )

  private val sparse = KeyBloom.empty(1024)
  (1 to 5).foreach(i => sparse.add(i.toLong))

  private def messages = Seq(
    message(0)(ClusterWire.writeLease(_, lease)),
    message(1)(ClusterWire.writeFiles(_, Seq(file))),
    message(2)(
      ClusterWire.writeRegistration(
        _,
        WorkerRegistration(WorkerInfo("w1", "http://h:1"), 3, 8, "x").withExchange(folder)
      )
    ),
    message(3)(ClusterWire.writeLoad(_, WorkerLoad(1, 2, 3, 4, Map("q1" -> 5L)))),
    message(4)(
      ClusterWire.writeHeartbeat(
        _,
        HeartbeatReply(Set("q2"), readers = Map(AttemptId("q1", 0, 1, 1) -> IndexedSeq(Set("2.0"))))
      )
    ),
    message(5)(ClusterWire.writeStats(_, IndexedSeq(BucketStats(0, 1, 2, 3)))),
    message(6)(
      ClusterWire.writeKeyColumns(
        _,
        Map(0 -> KeyStats(1, 9, Some(IndexedSeq(1L, 9L))), 1 -> KeyStats(1, 5, None, Some(sparse))),
        packed = true
      )
    ),
    message(6)(ClusterWire.writeKeyColumns(_, Map(1 -> KeyStats(1, 5, None, Some(sparse))))),
    message(7)(
      ClusterWire.writeLocation(_, ProducerLocation.At(WorkerInfo("w1", "http://h:1"), 2))
    ),
    message(7)(ClusterWire.writeLocation(_, ProducerLocation.Stopped("lost", retry = true))),
    message(8)(ClusterWire.writeError(_, IllegalStateException("x"))),
    message(9)(ClusterWire.writeFetch(_, FetchResult.Pages(IndexedSeq(page), 4L, true))),
    message(10)(ClusterWire.writeInts(_, Seq(1, 2))),
    message(11)(
      ClusterCoordinator.writeAssignment(
        _,
        Some(BucketAssignment(IndexedSeq(Seq(0, 1).toIndexedSeq), Some(1)))
      )
    )
  )

  // Filters of the most words are made for a few set ones, which writers do too
  private val largestBloom = 16 * KeyBloom.LargeMaxWords * 8L

  private def read(m: Array[Byte]): Unit =
    if m.nonEmpty then
      val reader = readers((m(0) & 0xff) % readers.size)
      bounded(m, more = largestBloom)(ClusterWire.read(m.drop(1))(reader))

  test("should read the messages that the fuzz tests change") {
    messages.foreach(read)
  }

  test("should limit the memory that all key filters of a message take") {
    val m = WireInput.Message(Array.empty)
    (1 to 16).foreach(_ => m.expand(KeyBloom.LargeMaxWords * 8L))
    intercept[WvletLangException](m.expand(8)).getMessage shouldContain "take more than"
  }

  test("should end any message of a cluster in a value or an error") {
    fuzz("cluster-wire").withSeedBytes(messages*)(read(_))
  }

  private val n    = ColRef(0, PType.Int64, "n")
  private val s    = ColRef(1, PType.Str, "s")
  private val plan =
    val values = RuntimePlan.Values(
      IndexedSeq(Column(ColumnId(0), "n", PType.Int64), Column(ColumnId(1), "s", PType.Str)),
      Batch(rows.columns.take(2), 3)
    )
    val exprs = IndexedSeq[VExpr](
      Arith(ArithOp.Mul, n, Const(3L, PType.Int64), PType.Int64),
      CaseWhen(
        Seq(Compare(CmpOp.Gt, n, Const(1L, PType.Int64)) -> Const("big", PType.Str)),
        None,
        PType.Str
      ),
      InList(s, Set("a", "c"), hasNullValue = false, negate = true),
      LikeExpr(s, "a!_%", negate = false, escape = Some('!')),
      Const(List(1L, "x", Map("k" -> 2L), java.math.BigDecimal("1.5")), PType.AnyT),
      RowFns("struct", Seq(n, s), PType.AnyT, nullSafe = true)("struct", List("a", "b")),
      InKeyBloom(n, sparse)
    )
    RuntimePlan.Project(
      values,
      exprs.map(BExpr(_)),
      exprs.indices.map(i => Column(ColumnId(10 + i), s"c${i}", exprs(i).ptype))
    )

  test("should end any plan fragment in a plan or an error") {
    val seed = FragmentCodec.encode(plan)
    FragmentCodec.decode(seed).explain shouldBe plan.explain
    fuzz("plan-fragment").withSeedBytes(seed) { b =>
      bounded(b, more = largestBloom)(FragmentCodec.decode(b, blooms = _ => sparse))
    }
  }

  test("should reject a plan fragment with a decimal type of a scale that no writer makes") {
    def cast(scale: Int) = FragmentCodec.encode(
      RuntimePlan.Project(
        plan,
        IndexedSeq(BExpr(Const(null, PType.Decimal(38, scale)))),
        IndexedSeq(Column(ColumnId(20), "d", PType.Decimal(38, scale)))
      )
    )
    FragmentCodec.decode(cast(2048), blooms = _ => sparse)
    intercept[WvletLangException](FragmentCodec.decode(cast(Int.MaxValue), blooms = _ => sparse))
      .getMessage shouldContain "a decimal of scale"
  }

  // `shallow`, where `level` comes twice or more in a row, with 200,000 of them: too deep to write
  private def deepen(shallow: Array[Byte], level: Array[Byte]): Array[Byte] =
    val at = shallow.indexOfSlice(level ++ level)
    at >= 0 shouldBe true
    shallow.take(at) ++ Array.fill(200000)(level).flatten ++ shallow.drop(at)

  private def ints(is: Int*): Array[Byte] =
    val b = ByteBuffer.allocate(4 * is.size)
    is.foreach(b.putInt)
    b.array()

  // The stack or the limit of WireInput.Message ends the reading, whichever comes first
  private def rejects(read: => Any): Unit =
    val e = intercept[WvletLangException](read)
    e.statusCode shouldBe StatusCode.CORRUPTED_EXCHANGE_PAGE
    Seq("nested more than", "StackOverflowError").exists(e.getMessage.contains) shouldBe true

  test("should reject a plan fragment nested too deeply") {
    val not = FragmentCodec.encode(
      RuntimePlan.Filter(plan, BExpr(NotExpr(NotExpr(NotExpr(n)))), Map.empty)
    )
    rejects(FragmentCodec.decode(deepen(not, ints(FragmentTags.NotExpr)), blooms = _ => sparse))

    val list = PType.ListT(PType.ListT(PType.ListT(PType.Int64)))
    val typ  = FragmentCodec.encode(
      RuntimePlan.Project(
        plan,
        IndexedSeq(BExpr(Const(null, list))),
        IndexedSeq(Column(ColumnId(20), "l", list))
      )
    )
    rejects(FragmentCodec.decode(deepen(typ, ints(FragmentTags.TList)), blooms = _ => sparse))

    val bucketed = (0 until 3).foldLeft[SourceDescriptor](parquetOf("/data/a", 1))((d, _) =>
      SourceDescriptor.Bucketed(d, "n", 4)
    )
    rejects(FragmentCodec.decode(deepen(scanOf(bucketed), ints(5))))
  }

  test("should reject a block of rows with a value nested too deeply") {
    val any   = PType.ListT(PType.Str)
    val block = SpillBlocks.encode(
      Batch(Array(Vec.fromValues(any, Seq(List(List(List(List("a"))))))), 1)
    )
    val one   = SpillValues.encode(1, _ => List(List("a")))
    val level = one.take(5)
    val deep  = deepen(block, level)
    // The length of the column's values: after 2 counts, the column's tag, and its nulls
    val length = ByteBuffer.wrap(block).getInt(10)
    ByteBuffer.wrap(deep).putInt(10, length + deep.length - block.length)
    rejects(SpillBlocks.decode(Schema(IndexedSeq(Field("l", any))), deep))
  }

  // A scan of files that have one path
  private def scanOf(path: String, files: Int): Array[Byte] = scanOf(parquetOf(path, files))

  private def parquetOf(path: String, files: Int): SourceDescriptor = SourceDescriptor.Parquet(
    "t",
    "/data",
    None,
    footerCache = true,
    declaredKeys = Nil,
    folderFiles = true,
    datasetFiles = true,
    partitionRowFilters = true,
    icebergRowGroups = true,
    versions = Some(LocalVersions(IndexedSeq.fill(files)(path -> FileVersion(1, 1))))
  )

  private def scanOf(d: SourceDescriptor): Array[Byte] =
    val source =
      new TableSource:
        def name: String                          = "t"
        def schema: Schema                        = Schema(IndexedSeq(Field("n", PType.Int64)))
        def scan(spec: ScanSpec): Iterator[Batch] = Iterator.empty
        override def descriptor: Option[SourceDescriptor] = Some(d)
    FragmentCodec.encode(
      RuntimePlan.Scan(source, IndexedSeq(Column(ColumnId(0), "n", PType.Int64)))
    )

  test("should not take a file that can't be opened for a damaged plan fragment") {
    val closed = IllegalStateException("The catalog is closed")
    intercept[IllegalStateException](
      FragmentCodec.decode(scanOf("/data/a", 1), files = _ => throw closed)
    ) shouldBeTheSameInstanceAs closed
  }

  test("should not take memory for paths that repeat a long one") {
    val bytes = scanOf("a" * (1 << 16), 2000)
    bounded(bytes)(
      intercept[WvletLangException](FragmentCodec.decode(bytes)).getMessage shouldContain "too long"
    )
  }

  test("should end any block of rows in rows or an error") {
    val seeds = Seq(true, false).map(SpillBlocks.encode(rows, _))
    fuzz("row-block").withSeedBytes(seeds*) { b =>
      bounded(b)(SpillBlocks.decode(schema, b))
    }
  }

  test("should not take memory for rows that a block doesn't have") {
    schema
      .fields
      .indices
      .foreach { i =>
        val one   = Schema(IndexedSeq(schema(i)))
        val bytes = SpillBlocks.encode(Batch(Array(rows.columns(i)), 3))
        ByteBuffer.wrap(bytes).putInt(0, Int.MaxValue - 8)
        bounded(bytes)(intercept[WvletLangException](SpillBlocks.decode(one, bytes)))
      }
  }

  test("should end any spool index in an index or an error") {
    val seed =
      SpoolIndex(
        ProducerTask("q1", 0, 1),
        2,
        IndexedSeq(SpoolEntry(0, 1L, SpoolLocation(0, 0L, 10))),
        IndexedSeq(BucketStats(0, 1, 2, 3))
      ).encode
    fuzz("spool-index").withSeedBytes(seed) { b =>
      val sealing = b.clone()
      if b.length > 4 then
        ByteBuffer.wrap(sealing).putInt(b.length - 4, Crc32c.of(b, 0, b.length - 4))
      bounded(b)(SpoolIndex.decode(sealing))
    }
  }

end ClusterWireFuzzTest
