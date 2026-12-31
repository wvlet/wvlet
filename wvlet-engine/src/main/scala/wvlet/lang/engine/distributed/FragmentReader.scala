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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.search.TextAnalyzer
import wvlet.lang.engine.catalog.ObjectDatabase
import wvlet.lang.engine.catalog.ObjectVersion
import wvlet.lang.engine.catalog.RemoteListing
import wvlet.lang.engine.catalog.RemoteTableVersion
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.CsvLayout
import wvlet.lang.engine.catalog.CsvPart
import wvlet.lang.engine.catalog.CsvText
import wvlet.lang.engine.catalog.FileVersion
import wvlet.lang.engine.catalog.JsonLayout
import wvlet.lang.engine.catalog.JsonPart
import wvlet.lang.engine.catalog.LocalVersions
import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.lang.engine.catalog.StoreAccess
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.catalog.lstore.ColumnStats
import wvlet.lang.engine.catalog.lstore.DataFile
import wvlet.lang.engine.catalog.lstore.LogColumn
import wvlet.lang.engine.catalog.lstore.LogDataFile
import wvlet.lang.engine.catalog.lstore.LogDeleteFile
import wvlet.lang.engine.catalog.lstore.LogTableFiles
import wvlet.lang.engine.exec.AsOfOp
import wvlet.lang.engine.exec.FrameSpec
import wvlet.lang.engine.exec.JoinKind
import wvlet.lang.engine.exec.SearchSpec
import wvlet.lang.engine.exec.NearestSpec
import wvlet.lang.engine.exec.SortDir
import wvlet.lang.engine.exec.SpillBlocks
import wvlet.lang.engine.exec.SpillValues
import wvlet.lang.engine.exec.WireInput
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.runtime.*
import wvlet.lang.engine.runtime.CommonSubexpressions.SharedRef
import wvlet.lang.model.plan.NearestMetric
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LogValue
import wvlet.uni.cloud.iceberg.IcebergColumnMetrics
import wvlet.uni.cloud.iceberg.IcebergDataFile
import wvlet.uni.cloud.parquet.ParquetFilter

import java.io.ByteArrayInputStream
import java.io.DataInputStream

/** Reads a plan fragment written by [[FragmentWriter]], see [[FragmentCodec]] */
private[distributed] class FragmentReader(
    bytes: Array[Byte],
    locals: LocalObjects,
    files: SourceDescriptor.Files => TableSource = SourceDescriptor.openFiles,
    blooms: Long => KeyBloom = FragmentCodec.noBlooms
):
  import FragmentTags as T

  private val in = WireInput.Message(bytes)

  def header(): Unit =
    val magic = in.readInt()
    if magic != FragmentCodec.Magic then
      throw StatusCode.INVALID_ARGUMENT.newException("Not a plan fragment")
    val version = in.readInt()
    if version != FragmentCodec.Version then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"A plan fragment of codec version ${version} can't be read by version ${FragmentCodec
              .Version}"
        )

  private def int(): Int          = in.readInt()
  private def long(): Long        = in.readLong()
  private def bool(): Boolean     = in.readBoolean()
  private def double(): Double    = in.readDouble()
  private def blob(): Array[Byte] = WireInput.bytes(in)
  private def str(): String       = WireInput.string(in)

  private def seq[A](f: => A): IndexedSeq[A] = IndexedSeq.fill(WireInput.count(in))(f)

  private def opt[A](f: => A): Option[A] =
    if bool() then
      Some(f)
    else
      None

  private def local[A](): A = locals.get(int()).asInstanceOf[A]

  def schema(): Schema = Schema(seq(Field(str(), ptype(), seq(str()).toList, bool(), opt(str()))))

  def ptype(): PType = in.nested(ptypeNode())

  private def ptypeNode(): PType =
    int() match
      case T.TDecimal =>
        PType.Decimal(int(), WireInput.decimalScale(int()))
      case T.TList =>
        PType.ListT(ptype())
      case T.TStruct =>
        PType.StructT(seq(str() -> ptype()).toList)
      case T.TMap =>
        val k = ptype()
        PType.MapT(k, ptype())
      case i if i >= 0 && i < T.simpleTypes.size =>
        T.simpleTypes(i)
      case tag =>
        throw StatusCode.UNEXPECTED_STATE.newException(s"Unknown type tag ${tag}")

  private def column(): Column = Column(ColumnId(int()), str(), ptype(), seq(str()).toList)
  private def columns(): IndexedSeq[Column] = seq(column())

  private def value(): Any =
    val b = blob()
    SpillValues.decode(b, 0, b.length, 1)(0)

  private def batch(): Batch =
    val types = seq(ptype())
    val n     = int()
    val b     = blob()
    val rows  = SpillBlocks.decode(Schema(types.map(Field("", _))), b)
    if rows.size != n then
      throw StatusCode.UNEXPECTED_STATE.newException(s"A batch of ${n} rows read ${rows.size}")
    rows

  private def bexpr(): BExpr                        = BExpr(expr())
  private def bexprs(): IndexedSeq[BExpr]           = seq(bexpr())
  private def counts(cond: BExpr): Map[ExprId, Int] =
    val subs = LiteralCountPositions.subConditions(cond.expr)
    seq((int(), int())).map((i, n) => subs(i).id -> n).toMap

  private def orderKey(): OrderKey = OrderKey(bexpr(), bool(), bool())

  private def source(): TableSource =
    int() match
      case T.Descriptor =>
        val d = descriptor()
        WireInput.outside(SourceDescriptor.open(d, files))
      case T.LocalSource =>
        local()
      case tag =>
        throw StatusCode.UNEXPECTED_STATE.newException(s"Unknown source tag ${tag}")

  private def descriptor(): SourceDescriptor = in.nested(descriptorNode())

  private def descriptorNode(): SourceDescriptor =
    // By the ordinals of SourceDescriptor's cases
    int() match
      case 0 =>
        SourceDescriptor.Parquet(
          str(),
          str(),
          opt(seq(str())),
          bool(),
          seq(seq(str())),
          bool(),
          bool(),
          bool(),
          bool(),
          opt(localVersions()),
          bool()
        )
      case 1 =>
        SourceDescriptor.Json(
          str(),
          str(),
          opt(fileVersion()),
          bool(),
          bool(),
          opt(JsonLayout(seq((str(), ptype())), seq(JsonPart(long(), long(), int()))))
        )
      case 2 =>
        SourceDescriptor.Csv(
          str(),
          str(),
          opt(fileVersion()),
          bool(),
          opt(
            CsvLayout(seq(str()), seq(ptype()), seq(CsvPart(long(), long(), int())), int().toByte)
          ),
          seq(CsvText(str(), str()))
        )
      case 3 =>
        SourceDescriptor.Generated(str(), double(), str())
      case 4 =>
        SourceDescriptor.Exchange(int(), str(), seq(str()), seq(ptype()), int())
      case 5 =>
        SourceDescriptor.Bucketed(descriptor(), str(), int())
      case 6 =>
        val name     = str()
        val location = str()
        val columns  = seq(logColumn())
        val keys     = seq(seq(str()))
        val deletes  = seq(LogDeleteFile(dataFile(), seq(logColumn())))
        SourceDescriptor.LStore(
          LogTableFiles(
            name,
            location,
            columns,
            keys,
            seq(LogDataFile(dataFile(), bool(), seq(deletes(int())), seq(logColumn()))),
            int(),
            bool(),
            bool(),
            opt(database()),
            bool(),
            bool(),
            seq(str() -> str()).toMap
          )
        )
      case 7 =>
        SourceDescriptor.EmptyLStore(
          str(),
          str(),
          Schema(seq(Field(str(), ptype(), seq(str()).toList, bool()))),
          seq(seq(str()))
        )
      case 8 =>
        SourceDescriptor.RemoteParquet(
          str(),
          str(),
          s3Settings(),
          bool(),
          seq(seq(str())),
          opt(objectVersion()),
          seq(RemoteListing(str(), bool(), seq((str(), opt(objectVersion()))))),
          opt(seq(str())),
          opt(RemoteTableVersion(str(), seq((str(), str())), seq((str(), objectVersion())))),
          bool()
        )
      case tag =>
        throw StatusCode.UNEXPECTED_STATE.newException(s"Unknown source descriptor tag ${tag}")

  private def storeAccess(): StoreAccess = StoreAccess(s3Settings(), opt(str()), opt(str()))

  private def s3Settings(): S3Settings = S3Settings(opt(str()), opt(str()), bool(), bool(), bool())

  private def localVersions(): LocalVersions =
    val metadata = opt(str())
    var path     = ""
    var time     = 0L
    val lengths  = WireInput.SharedText(bytes.length)
    val files    = seq {
      val shared = varint().toInt
      val n      = varint().toInt
      val sb     = StringBuilder()
      lengths.add(shared)
      sb.append(path.substring(0, shared))
      var i = 0
      while i < n do
        sb.append(varint().toChar)
        i += 1
      path = sb.toString
      val size = varint()
      val z    = varint()
      time += (z >>> 1) ^ -(z & 1)
      path -> FileVersion(size, time)
    }
    LocalVersions(files, metadata)

  private def fileVersion(): FileVersion = FileVersion(long(), long())

  private def varint(): Long =
    var x     = 0L
    var shift = 0
    var b     = in.readByte()
    while (b & 0x80) != 0 do
      x |= (b & 0x7fL) << shift
      shift += 7
      b = in.readByte()
    x | (b.toLong << shift)

  private def objectVersion(): ObjectVersion = ObjectVersion(long(), opt(str()), opt(str()))

  private def logColumn(): LogColumn = LogColumn(int(), str(), str())

  def sink(): WriteSink = WriteSink(
    str(),
    schema(),
    seq(int()),
    opt(str()),
    opt(DatabaseSink(str(), opt(database()), seq(int()), long())),
    opt(IcebergSink(str(), str(), seq(int()), long(), opt(database())))
  )

  def writtenFiles(): Seq[WrittenFile] = seq {
    val f = dataFile()
    val d = opt {
      IcebergDataFile(
        f.path,
        f.rows,
        f.bytes,
        seq(long()),
        seq(IcebergColumnMetrics(int(), long(), long(), opt(long()), opt(blob()), opt(blob())))
      )
    }
    WrittenFile(f.path, f.rows, f.bytes, f.stats, f.checksum, d, opt(blob()))
  }

  def database(): ObjectDatabase = ObjectDatabase(str(), storeAccess())

  private def dataFile(): DataFile = DataFile(
    str(),
    long(),
    long(),
    seq(ColumnStats(int(), logValue(), logValue(), long())),
    opt(long()),
    opt(str())
  )

  private def logValue(): LogValue = in.nested(logValueNode())

  private def logValueNode(): LogValue =
    // By the ordinals of LogValue's cases
    int() match
      case 0 =>
        LogValue.NullValue
      case 1 =>
        LogValue.BoolValue(bool())
      case 2 =>
        LogValue.LongValue(long())
      case 3 =>
        LogValue.DoubleValue(double())
      case 4 =>
        LogValue.StringValue(str())
      case 5 =>
        LogValue.ArrayValue(seq(logValue()))
      case tag =>
        throw StatusCode.UNEXPECTED_STATE.newException(s"Unknown statistics tag ${tag}")

  private def filter(): ParquetFilter = in.nested(filterNode())

  private def filterNode(): ParquetFilter =
    int() match
      case T.FCompare =>
        ParquetFilter.Compare(str(), ParquetFilter.Op.fromOrdinal(int()), filterValue())
      case T.FIsNull =>
        ParquetFilter.IsNull(str())
      case T.FIsNotNull =>
        ParquetFilter.IsNotNull(str())
      case T.FAnd =>
        ParquetFilter.And(filter(), filter())
      case T.FOr =>
        ParquetFilter.Or(filter(), filter())
      case T.FOneOf =>
        ParquetFilter.OneOf(str(), seq(filterValue()))
      case T.FNot =>
        ParquetFilter.Not(filter())
      case T.FLocal =>
        local()
      case tag =>
        throw StatusCode.UNEXPECTED_STATE.newException(s"Unknown filter tag ${tag}")

  private def filterValue(): Any =
    int() match
      case T.VDate =>
        java.time.LocalDate.ofEpochDay(long())
      case T.VInstant =>
        java.time.Instant.ofEpochSecond(long(), int().toLong)
      case _ =>
        value()

  def plan(): RuntimePlan = in.nested(planNode())

  private def planNode(): RuntimePlan =
    import RuntimePlan as P
    int() match
      case T.Scan =>
        P.Scan(source(), columns(), opt(seq(int())), opt(filter()))
      case T.Values =>
        P.Values(columns(), batch())
      case T.Filter =>
        val child = plan()
        val cond  = bexpr()
        P.Filter(child, cond, counts(cond))
      case T.Project =>
        P.Project(plan(), bexprs(), columns())
      case T.Sort =>
        P.Sort(plan(), seq(orderKey()), opt(long()))
      case T.Limit =>
        P.Limit(plan(), long(), long())
      case T.Aggregate =>
        val child = plan()
        val keys  = bexprs()
        val calls = seq(
          AggregateCall(
            str(),
            bexprs(),
            bool(),
            opt(bexpr()),
            ptype(),
            seq(SortDir(bool(), bool()))
          )
        )
        P.Aggregate(child, keys, calls, columns())
      case T.Join =>
        P.Join(
          plan(),
          plan(),
          JoinKind.fromOrdinal(int()),
          bexprs(),
          bexprs(),
          opt(bexpr()),
          bool()
        )
      case T.AsOfJoin =>
        P.AsOfJoin(
          plan(),
          plan(),
          JoinKind.fromOrdinal(int()),
          bexprs(),
          bexprs(),
          bexpr(),
          bexpr(),
          AsOfOp.fromOrdinal(int())
        )
      case T.InnerJoins =>
        P.InnerJoins(
          seq(plan()),
          seq {
            val cond = bexpr()
            JoinCondition(cond, counts(cond))
          }
        )
      case T.Union =>
        P.Union(seq(plan()), columns())
      case T.SetOp =>
        P.SetOp(plan(), plan(), bool(), bool(), columns())
      case T.Distinct =>
        P.Distinct(plan())
      case T.Sample =>
        val child = plan()
        val size  =
          int() match
            case 0 =>
              SampleSize.Percentage(double(), long())
            case _ =>
              SampleSize.Rows(long(), long())
        P.Sample(child, size)
      case T.Components =>
        P.Components(plan(), bexpr(), bexpr(), bool(), bool(), columns())
      case T.Reach =>
        P.Reach(plan(), bexpr(), bexpr(), opt(bexpr()), opt(long()), bool(), columns())
      case T.Window =>
        val child = plan()
        val calls = seq(
          WindowFunction(
            str(),
            bexprs(),
            bexprs(),
            seq(orderKey()),
            opt(FrameSpec(bool(), opt(long()), opt(long()))),
            bool(),
            ptype()
          )
        )
        P.Window(child, calls, columns())
      case T.Unnest =>
        P.Unnest(plan(), bexprs(), bool(), bool(), columns())
      case T.CTERef =>
        P.CTERef(local(), columns())
      case T.Search =>
        val child = plan()
        val spec  = SearchSpec(opt(str()).orNull, seq(str()).toIndexedSeq, TextAnalyzer.of(str()))
        P.SearchText(child, spec, bexprs(), columns().head, bool(), bool(), bool())
      case T.Nearest =>
        val child  = plan()
        val query  = opt(seq(double())).map(q => FlatDoubleList(q.toArray, 0, q.size)).orNull
        val metric = str()
        val spec   = NearestSpec(
          query,
          NearestMetric
            .of(metric)
            .getOrElse(
              throw StatusCode.UNEXPECTED_STATE.newException(s"Unknown nearest metric ${metric}")
            ),
          long(),
          opt(double())
        )
        P.Nearest(child, spec, bexpr(), column(), bool(), bool())
      case tag =>
        throw StatusCode.UNEXPECTED_STATE.newException(s"Unknown plan node tag ${tag}")
    end match

  end planNode

  def expr(): VExpr = in.nested(exprNode())

  private def exprNode(): VExpr =
    int() match
      case T.ColRef =>
        ColRef(int(), ptype(), str())
      case T.Const =>
        val t = ptype()
        Const(value(), t)
      case T.CastExpr =>
        CastExpr(expr(), ptype(), bool(), bool(), bool())
      case T.Arith =>
        Arith(ArithOp.fromOrdinal(int()), expr(), expr(), ptype())
      case T.Negate =>
        Negate(expr())
      case T.Compare =>
        Compare(CmpOp.fromOrdinal(int()), expr(), expr())
      case T.NullSafeDistinct =>
        NullSafeDistinct(expr(), expr(), bool())
      case T.AndExpr =>
        AndExpr(expr(), expr())
      case T.BetweenExpr =>
        BetweenExpr(expr(), expr(), expr(), ptype(), ptype(), bool())
      case T.OrExpr =>
        OrExpr(expr(), expr())
      case T.NotExpr =>
        NotExpr(expr())
      case T.IsNullExpr =>
        IsNullExpr(expr(), bool(), bool())
      case T.InList =>
        val child  = expr()
        val n      = int()
        val b      = blob()
        val values = SpillValues.decode(b, 0, b.length, n).toSet[Any]
        InList(child, values, bool(), bool(), bool(), bool())
      case T.InExprs =>
        InExprs(expr(), seq(expr()), bool())
      case T.Materialized =>
        Materialized(batch().columns(0))
      case T.CaseWhen =>
        CaseWhen(seq((expr(), expr())), opt(expr()), ptype(), bool(), bool(), bool())
      case T.Coalesce =>
        Coalesce(seq(expr()), ptype())
      case T.LikeExpr =>
        LikeExpr(expr(), str(), bool(), bool(), opt(int().toChar))
      case T.RowFn =>
        val name     = str()
        val args     = seq(expr())
        val t        = ptype()
        val nullSafe = bool()
        RowFn.of(name, args, t, fnRef(), nullSafe)
      case T.FusedDecimalMul =>
        FusedDecimalMul(expr(), expr().asInstanceOf[Arith], bool(), ptype())
      case T.PerDictEntry =>
        PerDictEntry(expr(), int(), expr())
      case T.PerSharedDictEntry =>
        PerSharedDictEntry(expr(), int(), expr())
      case T.SharedRef =>
        SharedRef(int(), ptype())
      case T.InKeyBloom =>
        val child = expr()
        InKeyBloom(child, KeyBloom.read(in))
      case T.InKeyBloomRef =>
        val child = expr()
        val id    = long()
        InKeyBloom(child, WireInput.outside(blooms(id)))
      case T.LocalExpr =>
        local()
      case tag =>
        throw StatusCode.UNEXPECTED_STATE.newException(s"Unknown expression tag ${tag}")
    end match

  end exprNode

  /** The reference of a row function, which makes its function */
  private def fnRef(): FnRef.Scalar | FnRef.Named =
    int() match
      case T.Scalar =>
        FnRef.Scalar(str(), seq(expr()), int())
      case T.Named =>
        FnRef.Named(str(), seq(param()).toList)
      case other =>
        throw StatusCode.UNEXPECTED_STATE.newException(s"Unknown function reference tag ${other}")

  private def param(): Any = in.nested(paramNode())

  private def paramNode(): Any =
    int() match
      case T.PNull =>
        null
      case T.PString =>
        str()
      case T.PInt =>
        int()
      case T.PLong =>
        long()
      case T.PDouble =>
        double()
      case T.PBool =>
        bool()
      case T.PTypeOf =>
        ptype()
      case T.PInterval =>
        Interval(int(), int(), long())
      case T.PExpr =>
        expr()
      case T.PList =>
        seq(param()).toList
      case T.PIndexed =>
        seq(param())
      case T.PValue =>
        value()
      case tag =>
        throw StatusCode.UNEXPECTED_STATE.newException(s"Unknown registry parameter tag ${tag}")

end FragmentReader
