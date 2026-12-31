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

import wvlet.lang.api.search.TextAnalyzer
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.JsonSource
import wvlet.lang.engine.catalog.MemTable
import wvlet.lang.engine.exec.NearestSpec
import wvlet.lang.engine.exec.SearchSpec
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.runtime.*
import wvlet.lang.engine.vector.*
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.lang.model.plan.NearestMetric
import wvlet.uni.test.UniTest

class FragmentCodecTest extends UniTest:
  private val n = ColRef(0, PType.Int64, "n")
  private val s = ColRef(1, PType.Str, "s")
  private val l = ColRef(2, PType.AnyT, "l")

  private val rows = Batch(
    Array(
      Vec.fromValues(PType.Int64, Seq(1L, 2L, null)),
      Vec.fromValues(PType.Str, Seq("a_x", "b", null)),
      Vec.fromValues(PType.AnyT, Seq(List(1L, 2L), Nil, null))
    ),
    3
  )

  private def col(i: Int, name: String, t: PType) = Column(ColumnId(i), name, t)

  private val values = RuntimePlan.Values(
    IndexedSeq(col(0, "n", PType.Int64), col(1, "s", PType.Str), col(2, "l", PType.AnyT)),
    rows
  )

  private val exprs: IndexedSeq[VExpr] = IndexedSeq(
    Arith(ArithOp.Mul, n, Const(3L, PType.Int64), PType.Int64),
    CaseWhen(
      Seq(Compare(CmpOp.Gt, n, Const(1L, PType.Int64)) -> Const("big", PType.Str)),
      Some(Const("small", PType.Str)),
      PType.Str
    ),
    BetweenExpr(
      n,
      Const(2.0, PType.Float64),
      Const(3L, PType.Int64),
      PType.Float64,
      PType.Int64,
      negate = true
    ),
    InList(s, Set("a_x", "c"), hasNullValue = false, negate = true),
    InList(s, Set("10", "c"), hasNullValue = true, negate = false, asciiBytes = true),
    LikeExpr(s, "a!_%", negate = false, escape = Some('!')),
    LikeExpr(s, "\uD800%", negate = true),
    Coalesce(Seq(s, Const("none", PType.Str)), PType.Str),
    IsNullExpr(n, negate = true),
    CastExpr(n, PType.Decimal(10, 2)),
    CastExpr(n, PType.Str, textBytes = true),
    Const(Interval(1, 2, 3L), PType.IntervalT),
    Const(List(1L, "x", Map("k" -> 2L)), PType.AnyT),
    RowFns("struct", Seq(n, s), PType.AnyT, nullSafe = true)("struct", List("a", "b")),
    RowFns("tuple_in", Seq(n, s), PType.Bool, nullSafe = true)(
      "tuple_in",
      "key",
      false,
      IndexedSeq(
        IndexedSeq(1L, "a_x"),
        IndexedSeq(2L, null),
        IndexedSeq(java.math.BigDecimal("1.50"), "x")
      )
    ),
    RowFns("list_transform", Seq(l), PType.AnyT)(
      "list_lambda",
      "list_transform",
      PType.AnyT,
      "text",
      false,
      false,
      Arith(ArithOp.Add, ColRef(0, PType.Int64, "x"), Const(1L, PType.Int64), PType.Int64),
      PType.Int64
    ),
    ScalarFunctions.lookup("upper", Seq(s)).getOrElse(fail("No upper"))
  )

  private val plan = RuntimePlan.Project(
    values,
    exprs.map(BExpr(_)),
    exprs.indices.map(i => col(10 + i, s"c${i}", exprs(i).ptype))
  )

  private def rowsOf(p: RuntimePlan): Seq[Seq[Any]] =
    p match
      case RuntimePlan.Project(RuntimePlan.Values(_, b), es, _) =>
        es.map(e => (0 until b.size).map(e.expr.eval(b).get))
      case other =>
        fail(s"Not a projection of values: ${other}")

  test("should decode a plan that explains and evaluates as the original") {
    val bytes   = FragmentCodec.encode(plan)
    val decoded = FragmentCodec.decode(bytes)
    decoded.explain shouldBe plan.explain
    rowsOf(decoded) shouldBe rowsOf(plan)
    FragmentCodec.encode(decoded).toSeq shouldBe bytes.toSeq
  }

  test("should keep how casts and IN lists read and write string bytes") {
    FragmentCodec.decode(FragmentCodec.encode(plan)) shouldMatch {
      case RuntimePlan.Project(_, es, _) =>
        val decoded = es.map(_.expr)
        decoded.collect { case c: CastExpr =>
          c
        } shouldBe
          exprs.collect { case c: CastExpr =>
            c
          }
        decoded.collect { case x: InList =>
          x
        } shouldBe
          exprs.collect { case x: InList =>
            x
          }
    }
  }

  test("should decode a search with its query and tokenizer") {
    for query <- Seq("title: \"a b\" OR c*", null) do
      val spec   = SearchSpec(query, IndexedSeq("title", "body"), TextAnalyzer.of("words+porter"))
      val search = RuntimePlan.SearchText(
        values,
        spec,
        IndexedSeq.fill(2)(BExpr(CastExpr(n, PType.Str))),
        col(20, "score", PType.Float64),
        true,
        false,
        true
      )
      val bytes   = FragmentCodec.encode(search)
      val decoded = FragmentCodec.decode(bytes)
      decoded shouldMatch { case s: RuntimePlan.SearchText =>
        s.spec shouldBe spec
        s.parallel shouldBe true
        s.topK shouldBe false
        s.index shouldBe true
      }
      decoded.explain shouldBe search.explain
      FragmentCodec.encode(decoded).toSeq shouldBe bytes.toSeq
  }

  test("should decode a nearest-neighbor search with its query, metric, and k") {
    for
      query  <- Seq(FlatDoubleList(Array(0.5, -1.0, Double.NaN), 0, 3), null)
      metric <- NearestMetric.values
    do
      val spec   = NearestSpec(query, metric, 10, Some(0.25))
      val search = RuntimePlan.Nearest(
        values,
        spec,
        BExpr(CastExpr(n, PType.ListT(PType.Float64))),
        col(20, "distance", PType.Float64),
        true,
        true
      )
      val bytes   = FragmentCodec.encode(search)
      val decoded = FragmentCodec.decode(bytes)
      decoded shouldMatch { case s: RuntimePlan.Nearest =>
        s.spec.effort shouldBe Some(0.25)
        s.index shouldBe true
        s.spec.metric shouldBe metric
        s.spec.k shouldBe 10L
        s.parallel shouldBe true
      }
      decoded.explain shouldBe search.explain
      FragmentCodec.encode(decoded).toSeq shouldBe bytes.toSeq
  }

  test("should decode a reachable walk with its seed and depth bound") {
    val walk = RuntimePlan.Reach(
      values,
      BExpr(n),
      BExpr(n),
      Some(BExpr(Compare(CmpOp.Gt, ColRef(0, PType.Int64, "origin"), Const(1L, PType.Int64)))),
      Some(3L),
      true,
      IndexedSeq(
        col(20, "origin", PType.Int64),
        col(21, "node", PType.Int64),
        col(22, "depth", PType.Int64)
      )
    )
    val bytes   = FragmentCodec.encode(walk)
    val decoded = FragmentCodec.decode(bytes)
    decoded shouldMatch { case r: RuntimePlan.Reach =>
      r.maxDepth shouldBe Some(3L)
      r.parallel shouldBe true
    }
    decoded.explain shouldBe walk.explain
    FragmentCodec.encode(decoded).toSeq shouldBe bytes.toSeq
  }

  test("should decode materialized values") {
    val m = Materialized(Vec.fromValues(PType.Int32, Seq(7, null, 9)))
    val p = RuntimePlan.Project(values, IndexedSeq(BExpr(m)), IndexedSeq(col(10, "m", PType.Int32)))
    // A materialized vector's signature is its identity, so only its values compare
    rowsOf(FragmentCodec.decode(FragmentCodec.encode(p))) shouldBe rowsOf(p)
  }

  test("should decode columns of every type, with binary values also inside lists") {
    val blob  = Blob.wrap(Array[Byte](0, -1, 65))
    val types = Seq[(PType, Any)](
      PType.Bool                                -> true,
      PType.Int32                               -> 1,
      PType.Int64                               -> 2L,
      PType.Float64                             -> 1.5,
      PType.Str                                 -> "a",
      PType.Date                                -> 3,
      PType.Timestamp                           -> 4L,
      PType.TimestampTz                         -> 5L,
      PType.TimeT                               -> 6L,
      PType.IntervalT                           -> Interval(1, 2, 3L),
      PType.BinaryT                             -> blob,
      PType.Null                                -> null,
      PType.AnyT                                -> List(blob, null),
      PType.Decimal(10, 2)                      -> java.math.BigDecimal("1.50"),
      PType.ListT(PType.TimeT)                  -> List(6L, null),
      PType.MapT(PType.Str, PType.BinaryT)      -> Map("k" -> blob),
      PType.StructT(List("b" -> PType.BinaryT)) -> Map("b" -> blob)
    )
    val columns = types.indices.map(i => col(i, s"c${i}", types(i)._1))
    val batch   = Batch(types.map((t, v) => Vec.fromValues(t, Seq(v, null))).toArray, 2)
    FragmentCodec.decode(FragmentCodec.encode(RuntimePlan.Values(columns, batch))) shouldMatch {
      case RuntimePlan.Values(cs, b) =>
        cs.map(_.ptype) shouldBe columns.map(_.ptype)
        b.columns.toSeq.map(_.get(0)) shouldBe batch.columns.toSeq.map(_.get(0))
        b.columns.forall(_.isNull(1)) shouldBe true
    }
  }

  test("should re-open a scanned source from its descriptor") {
    val src     = JsonSource("p", "spec/basic/person.json")
    val columns = IndexedSeq(col(0, "id", PType.Int64))
    val scan    = RuntimePlan.Scan(src, columns, Some(IndexedSeq(0)))
    FragmentCodec.decode(FragmentCodec.encode(scan)) match
      case RuntimePlan.Scan(o, cols, read, None) =>
        o.descriptor shouldBe src.descriptor
        cols shouldBe columns
        read shouldBe Some(IndexedSeq(0))
      case other =>
        fail(s"Not a scan: ${other}")
  }

  test("should decode the filter of a scan") {
    val src     = JsonSource("p", "spec/basic/person.json")
    val columns = IndexedSeq(col(0, "id", PType.Int64))
    val date    = java.time.LocalDate.of(2026, 12, 23)
    val filter  =
      !(ParquetFilter.OneOf("a", Seq("x", 1L, date)) || ParquetFilter.IsNull("b")) &&
        ParquetFilter.col("c") >= date
    val scan = RuntimePlan.Scan(src, columns, Some(IndexedSeq(0)), Some(filter))
    FragmentCodec.decode(FragmentCodec.encode(scan)) match
      case RuntimePlan.Scan(_, _, _, f) =>
        f shouldBe Some(filter)
      case other =>
        fail(s"Not a scan: ${other}")
  }

  test("should decode an exchange input as a placeholder for the task's buckets") {
    val input   = ExchangeInput(3, ExchangeMode.Hash, IndexedSeq(PType.Int64, PType.Decimal(12, 2)))
    val columns = IndexedSeq(col(5, "k", PType.Int64), col(6, "v", PType.Decimal(12, 2)))
    FragmentCodec.decode(FragmentCodec.encode(RuntimePlan.Scan(input, columns))) match
      case RuntimePlan.Scan(e: ExchangeInput, cols, None, None) =>
        e.stage shouldBe 3
        e.mode shouldBe ExchangeMode.Hash
        e.schema shouldBe input.schema
        cols shouldBe columns
        intercept[WvletLangException] {
          e.scan(wvlet.lang.engine.catalog.ScanSpec())
        }
      case other =>
        fail(s"Not an exchange input: ${other}")
  }

  test("should refer to objects that stay in this process only within it") {
    val mem  = MemTable("m", Schema(IndexedSeq(Field("x", PType.Int64))), Nil)
    val scan = RuntimePlan.Scan(mem, IndexedSeq(col(0, "x", PType.Int64)))
    intercept[WvletLangException] {
      FragmentCodec.encode(scan)
    }
    val locals = LocalObjects.table()
    FragmentCodec.decode(FragmentCodec.encode(scan, locals), locals) match
      case RuntimePlan.Scan(o, _, _, _) =>
        (o eq mem) shouldBe true
      case other =>
        fail(s"Not a scan: ${other}")
    locals.kinds shouldBe Set("source MemTable")
  }

  test("should reject another codec version") {
    val bytes = FragmentCodec.encode(values)
    bytes(7) = (bytes(7) + 1).toByte
    intercept[WvletLangException] {
      FragmentCodec.decode(bytes)
    }
  }

end FragmentCodecTest
