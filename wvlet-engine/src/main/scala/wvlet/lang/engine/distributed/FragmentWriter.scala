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
import wvlet.lang.engine.catalog.ObjectDatabase
import wvlet.lang.engine.catalog.ObjectVersion
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.FileVersion
import wvlet.lang.engine.catalog.LocalVersions
import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.lang.engine.catalog.StoreAccess
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.catalog.lstore.DataFile
import wvlet.lang.engine.catalog.lstore.LogColumn
import wvlet.lang.engine.exec.SpillBlocks
import wvlet.lang.engine.exec.SpillValues
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.runtime.*
import wvlet.lang.engine.runtime.CommonSubexpressions.SharedRef
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LogValue
import wvlet.uni.cloud.parquet.ParquetFilter

import java.io.ByteArrayOutputStream
import java.io.DataOutputStream

/** Writes a plan fragment, see [[FragmentCodec]] */
private[distributed] class FragmentWriter(
    locals: LocalObjects,
    blooms: KeyBloom => Option[Long] = _ => None,
    describe: TableSource => Option[SourceDescriptor] = _.descriptor
):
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

  // UTF-16 chars, so that any String reads back exactly
  private def str(s: String): Unit =
    int(s.length)
    out.writeChars(s)

  private def seq[A](xs: Iterable[A])(f: A => Unit): Unit =
    int(xs.size)
    xs.foreach(f)

  private def opt[A](o: Option[A])(f: A => Unit): Unit =
    bool(o.isDefined)
    o.foreach(f)

  private def local(kind: String, o: Any): Unit = int(locals.put(kind, o))

  def schema(s: Schema): Unit =
    int(s.size)
    s.fields
      .foreach { f =>
        str(f.name)
        ptype(f.ptype)
        int(f.qualifiers.size)
        f.qualifiers.foreach(str)
        bool(f.variant)
        opt(f.narrow)(str)
      }

  def ptype(t: PType): Unit =
    t match
      case PType.Decimal(p, s) =>
        int(T.TDecimal)
        int(p)
        int(s)
      case PType.ListT(e) =>
        int(T.TList)
        ptype(e)
      case PType.StructT(fields) =>
        int(T.TStruct)
        int(fields.size)
        fields.foreach { (n, t) =>
          str(n)
          ptype(t)
        }
      case PType.MapT(k, v) =>
        int(T.TMap)
        ptype(k)
        ptype(v)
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
  private def value(v: Any): Unit = blob(encodable(SpillValues.encode(1, _ => v)))

  // A value the vector codecs can't write is a user-visible error, not a crash
  private def encodable[A](f: => A): A =
    try
      f
    catch
      case e: IllegalArgumentException =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(s"A plan fragment can't hold: ${e.getMessage}", e)

  /** Rows with the types of their vectors */
  private def batch(b: Batch): Unit =
    seq(b.columns.toSeq)(v => ptype(v.ptype))
    int(b.size)
    blob(encodable(SpillBlocks.encode(b)))

  private def bexpr(b: BExpr): Unit                          = expr(b.expr)
  private def bexprs(bs: Iterable[BExpr]): Unit              = seq(bs)(bexpr)
  private def counts(cond: BExpr, m: Map[ExprId, Int]): Unit =
    val subs = LiteralCountPositions.subConditions(cond.expr)
    seq(subs.indices.flatMap(i => m.get(subs(i).id).map(i -> _))) { (i, n) =>
      int(i)
      int(n)
    }

  private def orderKey(k: OrderKey): Unit =
    bexpr(k.expr)
    bool(k.ascending)
    bool(k.nullsFirst)

  private def source(s: TableSource): Unit =
    describe(s) match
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
        opt(p.versions)(localVersions)
        bool(p.binaryAsString)
      case SourceDescriptor.Json(name, path, version, parallel, fromBytes, layout) =>
        str(name)
        str(path)
        opt(version)(fileVersion)
        bool(parallel)
        bool(fromBytes)
        opt(layout) { l =>
          seq(l.columns) { (c, t) =>
            str(c)
            ptype(t)
          }
          seq(l.parts)(p => textPart(p.start, p.end, p.rows))
        }
      case SourceDescriptor.Csv(name, path, version, parallel, layout, texts) =>
        str(name)
        str(path)
        opt(version)(fileVersion)
        bool(parallel)
        opt(layout) { l =>
          seq(l.header)(str)
          seq(l.types)(ptype)
          seq(l.parts)(p => textPart(p.start, p.end, p.rows))
          int(l.delimiter)
        }
        seq(texts) { t =>
          str(t.column)
          str(t.name)
        }
      case SourceDescriptor.Generated(catalog, sf, table) =>
        str(catalog)
        double(sf)
        str(table)
      case SourceDescriptor.Exchange(stage, mode, names, types, mergeKey) =>
        int(stage)
        str(mode)
        seq(names)(str)
        seq(types)(ptype)
        int(mergeKey)
      case SourceDescriptor.Bucketed(source, column, buckets) =>
        descriptor(source)
        str(column)
        int(buckets)
      case SourceDescriptor.LStore(t) =>
        str(t.name)
        str(t.location)
        seq(t.columns)(logColumn)
        seq(t.keys)(k => seq(k)(str))
        // Each delete file once: one may apply to every data file
        val deletes = t.files.flatMap(_.deletes).distinct
        val indexOf = deletes.zipWithIndex.toMap
        seq(deletes) { d =>
          dataFile(d.file)
          seq(d.keyColumns)(logColumn)
        }
        seq(t.files) { f =>
          dataFile(f.file)
          bool(f.older)
          seq(f.deletes)(d => int(indexOf(d)))
          seq(f.written)(logColumn)
        }
        int(t.tableFiles)
        bool(t.catalogStats)
        bool(t.deletable)
        opt(t.database)(database)
        bool(t.fileScans)
        bool(t.mergedKeys)
        seq(t.indexes.toSeq.sorted) { (k, v) =>
          str(k)
          str(v)
        }
      case SourceDescriptor.EmptyLStore(name, path, schema, keys) =>
        str(name)
        str(path)
        seq(schema.fields) { f =>
          str(f.name)
          ptype(f.ptype)
          seq(f.qualifiers)(str)
          bool(f.variant)
        }
        seq(keys)(k => seq(k)(str))
      case r: SourceDescriptor.RemoteParquet =>
        str(r.name)
        str(r.path)
        s3Settings(r.s3)
        bool(r.footerCache)
        seq(r.declaredKeys)(k => seq(k)(str))
        opt(r.file)(objectVersion)
        seq(r.listings) { l =>
          str(l.prefix)
          bool(l.recursive)
          seq(l.entries) { (name, version) =>
            str(name)
            opt(version)(objectVersion)
          }
        }
        opt(r.allowed)(ps => seq(ps)(str))
        opt(r.table) { t =>
          str(t.metadata)
          seq(t.digests) { (name, digest) =>
            str(name)
            str(digest)
          }
          seq(t.files) { (name, version) =>
            str(name)
            objectVersion(version)
          }
        }
        bool(r.binaryAsString)
    end match

  end descriptor

  private def storeAccess(a: StoreAccess): Unit =
    s3Settings(a.s3)
    opt(a.profile)(str)
    opt(a.endpoint)(str)

  private def s3Settings(s: S3Settings): Unit =
    opt(s.region)(str)
    opt(s.endpoint)(str)
    bool(s.pathStyle)
    bool(s.anonymous)
    bool(s.resolved)

  // Paths share long prefixes and times are close, so each file is written as what differs from the
  // file before: a folder may have thousands
  private def localVersions(v: LocalVersions): Unit =
    opt(v.metadata)(str)
    int(v.files.size)
    var path = ""
    var time = 0L
    v.files
      .foreach { (p, version) =>
        val max    = math.min(path.length, p.length)
        var shared = 0
        while shared < max && path.charAt(shared) == p.charAt(shared) do
          shared += 1
        varint(shared)
        varint(p.length - shared)
        // Chars as varints: one byte each for ASCII, and any String reads back exactly
        var i = shared
        while i < p.length do
          varint(p.charAt(i))
          i += 1
        varint(version.size)
        val delta = version.lastModified - time
        varint((delta << 1) ^ (delta >> 63))
        path = p
        time = version.lastModified
      }

  private def textPart(start: Long, end: Long, rows: Int): Unit =
    long(start)
    long(end)
    int(rows)

  private def fileVersion(v: FileVersion): Unit =
    long(v.size)
    long(v.lastModified)

  private def varint(v: Long): Unit =
    var x = v
    while (x & ~0x7fL) != 0 do
      out.writeByte(((x & 0x7f) | 0x80).toInt)
      x = x >>> 7
    out.writeByte(x.toInt)

  private def objectVersion(v: ObjectVersion): Unit =
    long(v.size)
    opt(v.etag)(str)
    opt(v.lastModified)(str)

  private def logColumn(c: LogColumn): Unit =
    int(c.id)
    str(c.name)
    str(c.dataType)

  def sink(s: WriteSink): Unit =
    str(s.dir)
    schema(s.schema)
    seq(s.sources)(int)
    opt(s.compression)(str)
    opt(s.database) { d =>
      str(d.root)
      opt(d.store)(database)
      seq(d.columnIds)(int)
      long(d.fileBytes)
    }
    opt(s.iceberg) { t =>
      str(t.root)
      str(t.marker)
      seq(t.fieldIds)(int)
      long(t.fileBytes)
      opt(t.store)(database)
    }

  def writtenFiles(fs: Seq[WrittenFile]): Unit =
    seq(fs) { f =>
      dataFile(DataFile(f.path, f.rows, f.bytes, f.stats, f.checksum))
      opt(f.iceberg) { d =>
        seq(d.splitOffsets)(long)
        seq(d.columns) { c =>
          int(c.fieldId)
          long(c.compressedSize)
          long(c.numValues)
          opt(c.numNulls)(long)
          opt(c.lower)(blob)
          opt(c.upper)(blob)
        }
      }
      opt(f.footer)(blob)
    }

  def database(d: ObjectDatabase): Unit =
    str(d.root)
    storeAccess(d.access)

  private def dataFile(f: DataFile): Unit =
    str(f.path)
    long(f.rows)
    long(f.bytes)
    seq(f.stats) { s =>
      int(s.columnId)
      logValue(s.min)
      logValue(s.max)
      long(s.nulls)
    }
    opt(f.checksum)(long)
    opt(f.format)(str)

  private def logValue(v: LogValue): Unit =
    int(v.ordinal)
    v match
      case LogValue.NullValue =>
        ()
      case LogValue.BoolValue(b) =>
        bool(b)
      case LogValue.LongValue(l) =>
        long(l)
      case LogValue.DoubleValue(d) =>
        double(d)
      case LogValue.StringValue(s) =>
        str(s)
      case LogValue.ArrayValue(vs) =>
        seq(vs)(logValue)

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
      case ParquetFilter.OneOf(c, values) =>
        int(T.FOneOf)
        str(c)
        seq(values)(filterValue)
      case ParquetFilter.Not(x) =>
        int(T.FNot)
        filter(x)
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
        counts(cond, literalCounts)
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
          counts(c.cond, c.literalCounts)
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
      case P.Reach(child, src, dst, seed, maxDepth, parallel, cols) =>
        int(T.Reach)
        plan(child)
        bexpr(src)
        bexpr(dst)
        opt(seed)(bexpr)
        opt(maxDepth)(long)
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
      case P.SearchText(child, spec, texts, score, parallel, topK, index) =>
        int(T.Search)
        plan(child)
        opt(Option(spec.query))(str)
        seq(spec.fields)(str)
        str(spec.analyzer.name)
        bexprs(texts)
        columns(IndexedSeq(score))
        bool(parallel)
        bool(topK)
        bool(index)
      case P.Nearest(child, spec, vector, distance, parallel, index) =>
        int(T.Nearest)
        plan(child)
        opt(Option(spec.query))(q => seq(q)(double))
        str(spec.metric.name)
        long(spec.k)
        opt(spec.effort)(double)
        bexpr(vector)
        column(distance)
        bool(parallel)
        bool(index)
      case P.TableFunction(_, fn, _, _) =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"User-defined table function ${fn.name} runs only in its own process, not on workers"
          )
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
      case CastExpr(child, t, tryCast, checked, textBytes) =>
        int(T.CastExpr)
        expr(child)
        ptype(t)
        bool(tryCast)
        bool(checked)
        bool(textBytes)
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
      case BetweenExpr(child, lo, hi, loType, hiType, negate) =>
        int(T.BetweenExpr)
        expr(child)
        expr(lo)
        expr(hi)
        ptype(loType)
        ptype(hiType)
        bool(negate)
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
      case InList(child, values, hasNullValue, negate, substringRegions, asciiBytes) =>
        int(T.InList)
        expr(child)
        val vs = values.toIndexedSeq
        int(vs.size)
        blob(encodable(SpillValues.encode(vs.size, vs)))
        bool(hasNullValue)
        bool(negate)
        bool(substringRegions)
        bool(asciiBytes)
      case InExprs(child, list, negate) =>
        int(T.InExprs)
        expr(child)
        seq(list)(expr)
        bool(negate)
      case Materialized(v) =>
        int(T.Materialized)
        batch(Batch(Array(v), v.size))
      case CaseWhen(whens, elseExpr, t, maskNulls, selectConsts, lookup) =>
        int(T.CaseWhen)
        seq(whens) { (c, v) =>
          expr(c)
          expr(v)
        }
        opt(elseExpr)(expr)
        ptype(t)
        bool(maskNulls)
        bool(selectConsts)
        bool(lookup)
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
      // An opaque function is held only by this process, with the row function around it
      case r @ RowFn(_, _, _, _, _, FnRef.Opaque(reason)) =>
        int(T.LocalExpr)
        local(s"function ${reason}", r)
      case r: RowFn =>
        int(T.RowFn)
        str(r.name)
        seq(r.args)(expr)
        ptype(r.ptype)
        bool(r.nullSafe)
        fnRef(r)
      // Workers lower the tree again
      case FusedArith(tree) =>
        expr(tree)
      case CompiledExpr(tree) =>
        expr(tree)
      case CompiledOutput(_, _, tree) =>
        expr(tree)
      case TempColumn(tree, _) =>
        expr(tree)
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
      case InKeyBloom(child, bloom) =>
        blooms(bloom) match
          case Some(id) =>
            int(T.InKeyBloomRef)
            expr(child)
            long(id)
          case None =>
            int(T.InKeyBloom)
            expr(child)
            bloom.write(out)
      case other =>
        int(T.LocalExpr)
        local(s"expression ${other.getClass.getSimpleName}", other)
    end match

  end expr

  private def fnRef(r: RowFn): Unit =
    r.ref match
      case FnRef.Opaque(reason) =>
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(s"An opaque function ${reason} is written as a local expression")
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
        // A constant of a tuple IN row: a decimal, a map, ...
        int(T.PValue)
        value(other)

end FragmentWriter
