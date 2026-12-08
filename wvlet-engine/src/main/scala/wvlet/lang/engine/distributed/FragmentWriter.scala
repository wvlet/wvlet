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
import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.exec.SpillBlocks
import wvlet.lang.engine.exec.SpillValues
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.runtime.*
import wvlet.lang.engine.runtime.CommonSubexpressions.SharedRef
import wvlet.lang.engine.vector.*
import wvlet.uni.cloud.parquet.ParquetFilter

import java.io.ByteArrayOutputStream
import java.io.DataOutputStream
import java.nio.charset.StandardCharsets

/** Tags of the kinds of values a fragment holds, shared by its writer and reader */
private[distributed] object FragmentTags:
  // Plan nodes, in the order of RuntimePlan's cases
  final val Scan        = 0
  final val Values      = 1
  final val Filter      = 2
  final val Project     = 3
  final val Sort        = 4
  final val Limit       = 5
  final val Aggregate   = 6
  final val Join        = 7
  final val AsOfJoin    = 8
  final val InnerJoins  = 9
  final val Union       = 10
  final val SetOp       = 11
  final val Distinct    = 12
  final val Sample      = 13
  final val Components  = 14
  final val Window      = 15
  final val Unnest      = 16
  final val CTERef      = 17
  final val LocalSource = 0
  final val Descriptor  = 1

  // Expressions
  final val ColRef             = 0
  final val Const              = 1
  final val CastExpr           = 2
  final val Arith              = 3
  final val Negate             = 4
  final val Compare            = 5
  final val NullSafeDistinct   = 6
  final val AndExpr            = 7
  final val OrExpr             = 8
  final val NotExpr            = 9
  final val IsNullExpr         = 10
  final val InList             = 11
  final val InExprs            = 12
  final val Materialized       = 13
  final val CaseWhen           = 14
  final val Coalesce           = 15
  final val LikeExpr           = 16
  final val RowFn              = 17
  final val FusedDecimalMul    = 18
  final val PerDictEntry       = 19
  final val PerSharedDictEntry = 20
  final val SharedRef          = 21
  final val LocalExpr          = 22

  // Function references
  final val Opaque = 0
  final val Scalar = 1
  final val Named  = 2

  // Registry parameters
  final val PNull     = 0
  final val PString   = 1
  final val PInt      = 2
  final val PLong     = 3
  final val PDouble   = 4
  final val PBool     = 5
  final val PTypeOf   = 6
  final val PInterval = 7
  final val PExpr     = 8
  final val PList     = 9
  final val PIndexed  = 10

  // Parquet filters
  final val FCompare   = 0
  final val FIsNull    = 1
  final val FIsNotNull = 2
  final val FAnd       = 3
  final val FOr        = 4
  final val FLocal     = 5
  final val VValue     = 0
  final val VDate      = 1
  final val VInstant   = 2

  // Types
  final val TDecimal = 100

  /** The types without parameters, by tag */
  val simpleTypes: IndexedSeq[PType] = IndexedSeq(
    PType.Bool,
    PType.Int32,
    PType.Int64,
    PType.Float64,
    PType.Str,
    PType.Date,
    PType.Timestamp,
    PType.TimestampTz,
    PType.IntervalT,
    PType.Null,
    PType.AnyT
  )

end FragmentTags

/** Writes a plan fragment, see [[FragmentCodec]] */
private[distributed] class FragmentWriter(locals: LocalObjects):
  import FragmentTags as T

  private val bytes = ByteArrayOutputStream()
  private val out   = DataOutputStream(bytes)

  def result: Array[Byte] =
    out.flush()
    bytes.toByteArray

  def header(): Unit =
    out.writeInt(FragmentCodec.Magic)
    out.writeInt(FragmentCodec.Version)

  private def int(i: Int): Unit          = out.writeInt(i)
  private def long(l: Long): Unit        = out.writeLong(l)
  private def bool(b: Boolean): Unit     = out.writeBoolean(b)
  private def double(d: Double): Unit    = out.writeDouble(d)
  private def blob(b: Array[Byte]): Unit =
    int(b.length)
    out.write(b)

  private def str(s: String): Unit = blob(s.getBytes(StandardCharsets.UTF_8))

  private def seq[A](xs: Iterable[A])(f: A => Unit): Unit =
    int(xs.size)
    xs.foreach(f)

  private def opt[A](o: Option[A])(f: A => Unit): Unit =
    bool(o.isDefined)
    o.foreach(f)

  private def local(kind: String, o: Any): Unit = int(locals.put(kind, o))

  def ptype(t: PType): Unit =
    t match
      case PType.Decimal(p, s) =>
        int(T.TDecimal)
        int(p)
        int(s)
      case other =>
        val i = T.simpleTypes.indexOf(other)
        if i < 0 then
          throw StatusCode.NOT_IMPLEMENTED.newException(s"Unknown type in a plan fragment: ${t}")
        int(i)

  private def column(c: Column): Unit =
    int(c.id.value)
    str(c.name)
    ptype(c.ptype)
    seq(c.qualifiers)(str)

  private def columns(cs: Iterable[Column]): Unit = seq(cs)(column)

  /** A value of any engine type, as an `AnyT` vector holds it */
  private def value(v: Any): Unit = blob(SpillValues.encode(1, _ => v))

  /** Rows with the types of their vectors */
  private def batch(b: Batch): Unit =
    seq(b.columns.toSeq)(v => ptype(v.ptype))
    int(b.size)
    blob(SpillBlocks.encode(b))

  private def bexpr(b: BExpr): Unit             = expr(b.expr)
  private def bexprs(bs: Iterable[BExpr]): Unit = seq(bs)(bexpr)
  private def counts(m: Map[String, Int]): Unit =
    seq(m.toSeq) { (k, n) =>
      str(k)
      int(n)
    }

  private def orderKey(k: OrderKey): Unit =
    bexpr(k.expr)
    bool(k.ascending)
    bool(k.nullsFirst)

  private def source(s: TableSource): Unit =
    s.descriptor match
      case Some(d) =>
        int(T.Descriptor)
        descriptor(d)
      case None =>
        int(T.LocalSource)
        local(s"source ${s.getClass.getSimpleName}", s)

  private def descriptor(d: SourceDescriptor): Unit =
    int(d.ordinal)
    d match
      case p: SourceDescriptor.Parquet =>
        str(p.name)
        str(p.path)
        opt(p.files)(fs => seq(fs)(str))
        bool(p.footerCache)
        seq(p.declaredKeys)(k => seq(k)(str))
        bool(p.folderFiles)
        bool(p.datasetFiles)
        bool(p.partitionRowFilters)
        bool(p.icebergRowGroups)
      case SourceDescriptor.Json(name, path) =>
        str(name)
        str(path)
      case SourceDescriptor.Csv(name, path) =>
        str(name)
        str(path)
      case SourceDescriptor.Generated(catalog, sf, table) =>
        str(catalog)
        double(sf)
        str(table)

  private def filter(f: ParquetFilter): Unit =
    f match
      case ParquetFilter.Compare(c, op, v) =>
        int(T.FCompare)
        str(c)
        int(op.ordinal)
        filterValue(v)
      case ParquetFilter.IsNull(c) =>
        int(T.FIsNull)
        str(c)
      case ParquetFilter.IsNotNull(c) =>
        int(T.FIsNotNull)
        str(c)
      case ParquetFilter.And(a, b) =>
        int(T.FAnd)
        filter(a)
        filter(b)
      case ParquetFilter.Or(a, b) =>
        int(T.FOr)
        filter(a)
        filter(b)
      case in: ParquetFilter.In =>
        int(T.FLocal)
        local("key set filter", in)

  // A filter compares Parquet statistics with dates and timestamps as java.time values
  private def filterValue(v: Any): Unit =
    v match
      case d: java.time.LocalDate =>
        int(T.VDate)
        long(d.toEpochDay)
      case t: java.time.Instant =>
        int(T.VInstant)
        long(t.getEpochSecond)
        int(t.getNano)
      case other =>
        int(T.VValue)
        value(other)

  def plan(p: RuntimePlan): Unit =
    import RuntimePlan as P
    p match
      case P.Scan(src, cols, read, f) =>
        int(T.Scan)
        source(src)
        columns(cols)
        opt(read)(r => seq(r)(int))
        opt(f)(filter)
      case P.Values(cols, rows) =>
        int(T.Values)
        columns(cols)
        batch(rows)
      case P.Filter(child, cond, literalCounts) =>
        int(T.Filter)
        plan(child)
        bexpr(cond)
        counts(literalCounts)
      case P.Project(child, exprs, cols) =>
        int(T.Project)
        plan(child)
        bexprs(exprs)
        columns(cols)
      case P.Sort(child, keys, limit) =>
        int(T.Sort)
        plan(child)
        seq(keys)(orderKey)
        opt(limit)(long)
      case P.Limit(child, limit, offset) =>
        int(T.Limit)
        plan(child)
        long(limit)
        long(offset)
      case P.Aggregate(child, keys, calls, cols) =>
        int(T.Aggregate)
        plan(child)
        bexprs(keys)
        seq(calls) { c =>
          str(c.name)
          bexprs(c.args)
          bool(c.distinct)
          opt(c.filter)(bexpr)
          ptype(c.ptype)
          seq(c.order) { d =>
            bool(d.ascending)
            bool(d.nullsFirst)
          }
        }
        columns(cols)
      case P.Join(left, right, kind, leftKeys, rightKeys, residual, buildLeft) =>
        int(T.Join)
        plan(left)
        plan(right)
        int(kind.ordinal)
        bexprs(leftKeys)
        bexprs(rightKeys)
        opt(residual)(bexpr)
        bool(buildLeft)
      case P.AsOfJoin(left, right, kind, leftKeys, rightKeys, leftValue, rightValue, op) =>
        int(T.AsOfJoin)
        plan(left)
        plan(right)
        int(kind.ordinal)
        bexprs(leftKeys)
        bexprs(rightKeys)
        bexpr(leftValue)
        bexpr(rightValue)
        int(op.ordinal)
      case P.InnerJoins(inputs, conds) =>
        int(T.InnerJoins)
        seq(inputs)(plan)
        seq(conds) { c =>
          bexpr(c.cond)
          counts(c.literalCounts)
        }
      case P.Union(inputs, cols) =>
        int(T.Union)
        seq(inputs)(plan)
        columns(cols)
      case P.SetOp(left, right, intersect, all, cols) =>
        int(T.SetOp)
        plan(left)
        plan(right)
        bool(intersect)
        bool(all)
        columns(cols)
      case P.Distinct(child) =>
        int(T.Distinct)
        plan(child)
      case P.Sample(child, size) =>
        int(T.Sample)
        plan(child)
        size match
          case SampleSize.Percentage(pct, seed) =>
            int(0)
            double(pct)
            long(seed)
          case SampleSize.Rows(rows, seed) =>
            int(1)
            long(rows)
            long(seed)
      case P.Components(child, src, dst, unionFind, parallel, cols) =>
        int(T.Components)
        plan(child)
        bexpr(src)
        bexpr(dst)
        bool(unionFind)
        bool(parallel)
        columns(cols)
      case P.Window(child, calls, cols) =>
        int(T.Window)
        plan(child)
        seq(calls) { c =>
          str(c.name)
          bexprs(c.args)
          bexprs(c.partitionBy)
          seq(c.orderBy)(orderKey)
          opt(c.frame) { f =>
            bool(f.rows)
            opt(f.start)(long)
            opt(f.end)(long)
          }
          bool(c.ignoreNulls)
          ptype(c.ptype)
        }
        columns(cols)
      case P.Unnest(child, lists, keepInput, outer, cols) =>
        int(T.Unnest)
        plan(child)
        bexprs(lists)
        bool(keepInput)
        bool(outer)
        columns(cols)
      case P.CTERef(cte, cols) =>
        int(T.CTERef)
        local("shared CTE", cte)
        columns(cols)
    end match

  end plan

  def expr(e: VExpr): Unit =
    e match
      case ColRef(index, t, name) =>
        int(T.ColRef)
        int(index)
        ptype(t)
        str(name)
      case Const(v, t) =>
        int(T.Const)
        ptype(t)
        value(v)
      case CastExpr(child, t, tryCast) =>
        int(T.CastExpr)
        expr(child)
        ptype(t)
        bool(tryCast)
      case Arith(op, l, r, t) =>
        int(T.Arith)
        int(op.ordinal)
        expr(l)
        expr(r)
        ptype(t)
      case Negate(child) =>
        int(T.Negate)
        expr(child)
      case Compare(op, l, r) =>
        int(T.Compare)
        int(op.ordinal)
        expr(l)
        expr(r)
      case NullSafeDistinct(l, r, negate) =>
        int(T.NullSafeDistinct)
        expr(l)
        expr(r)
        bool(negate)
      case AndExpr(l, r) =>
        int(T.AndExpr)
        expr(l)
        expr(r)
      case OrExpr(l, r) =>
        int(T.OrExpr)
        expr(l)
        expr(r)
      case NotExpr(child) =>
        int(T.NotExpr)
        expr(child)
      case IsNullExpr(child, negate, deferred) =>
        int(T.IsNullExpr)
        expr(child)
        bool(negate)
        bool(deferred)
      case InList(child, values, hasNullValue, negate, substringRegions) =>
        int(T.InList)
        expr(child)
        val vs = values.toIndexedSeq
        int(vs.size)
        blob(SpillValues.encode(vs.size, vs))
        bool(hasNullValue)
        bool(negate)
        bool(substringRegions)
      case InExprs(child, list, negate) =>
        int(T.InExprs)
        expr(child)
        seq(list)(expr)
        bool(negate)
      case Materialized(v) =>
        int(T.Materialized)
        batch(Batch(Array(v), v.size))
      case CaseWhen(whens, elseExpr, t, maskNulls, selectConsts) =>
        int(T.CaseWhen)
        seq(whens) { (c, v) =>
          expr(c)
          expr(v)
        }
        opt(elseExpr)(expr)
        ptype(t)
        bool(maskNulls)
        bool(selectConsts)
      case Coalesce(args, t) =>
        int(T.Coalesce)
        seq(args)(expr)
        ptype(t)
      case LikeExpr(child, pattern, negate, caseInsensitive, escape) =>
        int(T.LikeExpr)
        expr(child)
        str(pattern)
        bool(negate)
        bool(caseInsensitive)
        opt(escape)(c => int(c.toInt))
      case r: RowFn =>
        int(T.RowFn)
        str(r.name)
        seq(r.args)(expr)
        ptype(r.ptype)
        bool(r.nullSafe)
        fnRef(r)
      case FusedDecimalMul(x, inner, innerLeft, t) =>
        int(T.FusedDecimalMul)
        expr(x)
        expr(inner)
        bool(innerLeft)
        ptype(t)
      case PerDictEntry(inner, column, localExpr) =>
        int(T.PerDictEntry)
        expr(inner)
        int(column)
        expr(localExpr)
      case PerSharedDictEntry(inner, column, localExpr) =>
        int(T.PerSharedDictEntry)
        expr(inner)
        int(column)
        expr(localExpr)
      case SharedRef(k, t) =>
        int(T.SharedRef)
        int(k)
        ptype(t)
      case other =>
        int(T.LocalExpr)
        local(s"expression ${other.getClass.getSimpleName}", other)
    end match

  end expr

  private def fnRef(r: RowFn): Unit =
    r.ref match
      case FnRef.Opaque(reason) =>
        int(T.Opaque)
        str(reason)
        local(s"function ${reason}", r.f)
      case FnRef.Scalar(name, args, index) =>
        int(T.Scalar)
        str(name)
        seq(args)(expr)
        int(index)
      case FnRef.Named(entry, params) =>
        int(T.Named)
        str(entry)
        seq(params)(param)

  private def param(p: Any): Unit =
    p match
      case null =>
        int(T.PNull)
      case s: String =>
        int(T.PString)
        str(s)
      case i: Int =>
        int(T.PInt)
        int(i)
      case l: Long =>
        int(T.PLong)
        long(l)
      case d: Double =>
        int(T.PDouble)
        double(d)
      case b: Boolean =>
        int(T.PBool)
        bool(b)
      case t: PType =>
        int(T.PTypeOf)
        ptype(t)
      case iv: Interval =>
        int(T.PInterval)
        int(iv.months)
        int(iv.days)
        long(iv.micros)
      case e: VExpr =>
        int(T.PExpr)
        expr(e)
      case xs: List[?] =>
        int(T.PList)
        seq(xs)(param)
      case xs: IndexedSeq[?] =>
        int(T.PIndexed)
        seq(xs)(param)
      case other =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(s"Unknown registry parameter in a plan fragment: ${other.getClass.getName}")

end FragmentWriter
