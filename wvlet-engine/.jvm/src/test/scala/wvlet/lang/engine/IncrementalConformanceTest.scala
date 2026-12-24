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
package wvlet.lang.engine

import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.pipeline.ContextWindow
import wvlet.lang.compiler.pipeline.DeltaRead
import wvlet.lang.compiler.pipeline.IncrementalDelta
import wvlet.lang.compiler.pipeline.KeyedDelta
import wvlet.lang.api.Span.NoSpan
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.GenericLiteral
import wvlet.lang.model.expr.SingleQuoteString
import wvlet.lang.model.plan.Relation
import wvlet.lang.engine.catalog.DataFileWriter
import wvlet.lang.engine.catalog.MemTable
import wvlet.lang.engine.incremental.FileDiff
import wvlet.lang.engine.incremental.KeyedChange
import wvlet.lang.engine.incremental.KeyedDeletes
import wvlet.lang.engine.incremental.RowDeletes
import wvlet.lang.engine.incremental.ZSet
import wvlet.lang.engine.vector.Field
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.Schema
import wvlet.lang.engine.vector.ValueOps
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONLong
import wvlet.uni.json.JSON.JSONNull
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.test.UniTest

import scala.io.Source
import scala.util.Using

/**
  * Replays the traces of the Lean model of incremental models (formal/WvletFormal/Incremental/,
  * exported by `lake exe incremental-traces`). The model proves that the delta of a query with
  * linear operators and inner and left joins over the file diff of its sources, applied to the
  * model's table by whole-row match, equals a full rebuild. For each traced source change and
  * query, this test takes the file diff with [[FileDiff]], runs the delta plan's adding and
  * removing terms ([[IncrementalDelta.terms]]) on the engine, with the sources' old and new
  * versions, cancels them with [[ZSet.consolidate]], and applies the change to the model's table
  * files with [[RowDeletes]]: each step must match the model, a failed apply included. For an
  * aggregation, `distinct`, or window functions ([[KeyedDelta]]), it takes the keys of the changed
  * input rows from the delta plan of the operator's keyed input, recomputes the rows of those keys
  * over the new sources with the key filter, and, for an insert-only change of aggregates that
  * merge, merges the stored rows with the aggregates of the inserted rows ([[KeyedChange.merge]]).
  * For a moved time window, it runs the window's terms ([[ContextWindow.terms]]) at the new time
  * over the sources' old versions.
  */
class IncrementalConformanceTest extends UniTest:

  private val fixture: Map[String, JSONValue] =
    val text =
      Using.resource(
        Source.fromInputStream(
          getClass.getResourceAsStream("/wvlet/lang/engine/incremental/incremental-traces.json")
        )
      )(_.mkString)
    obj(JSON.parse(text))

  private def obj(v: JSONValue): Map[String, JSONValue] =
    v match
      case JSONObject(entries) =>
        entries.toMap
      case other =>
        fail(s"Expected a JSON object: ${other.toJSON}")

  private def arr(v: JSONValue): List[JSONValue] =
    v match
      case JSONArray(elems) =>
        elems.toList
      case other =>
        fail(s"Expected a JSON array: ${other.toJSON}")

  private def str(v: JSONValue): String =
    v match
      case JSONString(s) =>
        s
      case other =>
        other.toJSON

  private def long(v: JSONValue): Long =
    v match
      case JSONLong(n) =>
        n
      case other =>
        fail(s"Expected a number: ${other.toJSON}")

  private def row(v: JSONValue): ZSet.Row =
    arr(v)
      .map {
        case _: JSONNull =>
          null
        case n =>
          long(n)
      }
      .toIndexedSeq

  private def rows(v: JSONValue): Seq[ZSet.Row] = arr(v).map(row)

  private def files(v: JSONValue): Seq[(Long, Seq[ZSet.Row])] = arr(v).map { f =>
    val o = obj(f)
    long(o("id")) -> rows(o("rows"))
  }

  private def show(r: ZSet.Row): String = r
    .map(v => Option(v).fold("null")(_.toString))
    .mkString("[", ", ", "]")

  private def sorted(rs: Seq[ZSet.Row]): Seq[String] = rs.map(show).sorted

  private val schema = Schema(IndexedSeq(Field("c0", PType.Int64), Field("c1", PType.Int64)))

  private val engine   = WvletEngine()
  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private val queries = Map(
    "scan"    -> "select c0, c1 from s0",
    "filter"  -> "select c0, c1 from s0 where c0 > 1",
    "project" -> "select c0 + 1 as c0, c1 from s0",
    "union"   ->
      "select c0, c1 from s0 where c1 is not null union all select c1 as c0, c0 as c1 from s1",
    "join"        -> "select s0.c1 as c0, s1.c0 as c1 from s0 join s1 on s0.c0 = s1.c1",
    "self_join"   -> "select a.c0 as c0, b.c0 as c1 from s0 as a join s0 as b on a.c1 = b.c1",
    "join_filter" ->
      "select s0.c0 + 1 as c0, s1.c0 as c1 from s0 join s1 on s0.c0 = s1.c1 where s0.c1 is not null",
    "three_way_join" ->
      "select s0.c1 as c0, t.c0 as c1 from s0 join s1 on s0.c0 = s1.c1 join s1 as t on s0.c0 = t.c1",
    "join_union" ->
      "select s0.c1 as c0, s1.c0 as c1 from s0 join s1 on s0.c0 = s1.c1 union all select c0, c1 from s1",
    "left_join" -> "select s0.c1 as c0, s1.c0 as c1 from s0 left join s1 on s0.c0 = s1.c1",
    "left_join_unmatched" ->
      "select s0.c0, s0.c1 from s0 left join s1 on s0.c0 = s1.c1 where s1.c1 is null",
    "left_join_chain" ->
      "select s1.c0 as c0, t.c0 as c1 from s0 left join s1 on s0.c0 = s1.c1 left join s1 as t on s1.c0 = t.c0",
    "left_join_right_join" ->
      "select s0.c1 as c0, j.c0 as c1 from s0 left join (select s0.c0 as c0, s1.c0 as c1 from s0 join s1 on s0.c0 = s1.c1) as j on s0.c0 = j.c0",
    "left_join_right_left_join" ->
      "select s1.c1 as c0, j.c0 as c1 from s1 left join (select s0.c1 as c0, s1.c0 as c1 from s0 left join s1 on s0.c0 = s1.c1) as j on s1.c0 = j.c0",
    "left_join_self" ->
      "select a.c0 as c0, b.c0 as c1 from s0 as a left join s0 as b on a.c0 = b.c0 and a.c1 > b.c1",
    "left_join_then_join" ->
      "select s1.c0 as c0, t.c0 as c1 from s0 left join s1 on s0.c0 = s1.c1 join s1 as t on s0.c0 = t.c1",
    "left_join_union_values" ->
      "select s0.c1 as c0, s1.c0 as c1 from s0 left join s1 on s0.c0 = s1.c1 union all select a as c0, b as c1 from (values (7, 7), (8, null)) as v(a, b)"
  )

  private val aggQueries = Map(
    "group_sum"    -> "select c0, count(*) as n, sum(c1) as s, max(c1) as m from s0 group by c0",
    "group_having" ->
      "select c0, count(*) as n, sum(c1) as s, max(c1) as m from s0 group by c0 having count(*) >= 2",
    "group_join" ->
      "select s1.c0 as c0, count(*) as n, sum(s0.c1) as s from s0 join s1 on s0.c0 = s1.c1 group by s1.c0",
    "group_left_join" ->
      "select s1.c0 as c0, count(*) as n, sum(s0.c1) as s from s0 left join s1 on s0.c0 = s1.c1 group by s1.c0",
    "distinct"    -> "select distinct c1 from s0",
    "window_rank" ->
      "select c0, c1, rank() over (partition by c0 order by c1 desc nulls last) as r from s0",
    "window_first" ->
      "select c0, c1, r from (select c0, c1, rank() over (partition by c0 order by c1 desc nulls last) as r from s0) where r = 1",
    "window_left_join" ->
      "select c0, c1, rank() over (partition by c0 order by c1 desc nulls last) as r from (select s0.c0 as c0, s1.c0 as c1 from s0 left join s1 on s0.c0 = s1.c1)"
  )

  // Compiles a SQL query and gives its plan with the compilation's context
  private def compiled[A](query: String)(f: Context ?=> Relation => A): A =
    val unit      = CompilationUnit.fromSqlString(query)
    val result    = compiler.compileSingleUnit(unit)
    given Context = result.context
    f(EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${query}")))

  private def execute(r: Relation)(using ctx: Context): EngineResult = engine.execute(
    GenSQL.expand(r, ctx)
  )

  // Runs the terms of the delta plan of `q` that add rows (side "plus") or remove them ("minus"),
  // its changed scans reading table <source>_plus or <source>_minus, and the others <source>_old,
  // <source>_new, or <source>_none
  private def terms(q: Relation, side: String, changed: Set[String])(using Context): Seq[ZSet.Row] =
    IncrementalDelta
      .terms(
        q,
        (name, _) => changed.contains(name),
        (name, read) =>
          read match
            case DeltaRead.Inserted =>
              Some(s"${name}_plus")
            case DeltaRead.Deleted =>
              Some(s"${name}_minus")
            case DeltaRead.Old =>
              Some(s"${name}_old")
            case DeltaRead.New =>
              Some(s"${name}_new")
            case DeltaRead.Empty =>
              Some(s"${name}_none"),
        plus = side == "plus"
      )
      .flatMap(t => ZSet.rowsOf(execute(t).batches))

  private def run(query: String, side: String, changed: Set[String]): Seq[ZSet.Row] =
    compiled(query)(q => terms(q, side, changed))

  // The change of an aggregation: the rows of the keys of the changed input rows, recomputed over
  // the new sources, minus the old rows of those keys. Checks the keys, and the merge of an
  // insert-only change, against the model
  private def aggregationDelta(
      query: String,
      changed: Set[String],
      old: Seq[ZSet.Row],
      c: Map[String, JSONValue]
  ): Seq[(ZSet.Row, Long)] =
    compiled(query) { q =>
      val k = KeyedDelta
        .of(q)
        .getOrElse(fail(s"No aggregation in ${query}"))
        .fold(fail(_), identity)
      val keyPositions = 0 until k.keyCount
      val keys         = ZSet
        .consolidate(
          terms(k.keyed, "plus", changed).iterator,
          terms(k.keyed, "minus", changed).iterator
        )
        .map((r, _) => keyPositions.map(r(_)))
        .distinctBy(KeyedChange.keyOf(_, keyPositions))
      sorted(keys) shouldBe sorted(rows(c("keys")))
      val keySet = keys.map(KeyedChange.keyOf(_, keyPositions)).toSet

      // Recompute the keys' rows over the new sources, filtered by key
      val keySchema = Schema(
        keyPositions.map(i => Field(KeyedDelta.keyColumnName(i), PType.Int64)).toIndexedSeq
      )
      engine
        .catalog
        .register(MemTable("changed_keys", keySchema, Seq(ZSet.batchOf(keySchema, keys))))
      val filter = KeyedDelta.keyFilter(
        k.keyNames,
        "changed_keys",
        keyPositions.filter(i => keys.exists(_(i) == null)).toSet,
        keyPositions.filter(i => keys.exists(_(i) != null)).toSet,
        q.span
      )
      val result = execute(
        KeyedDelta.filtered(
          IncrementalDelta.substitute(q, name => Some(s"${name}_new")),
          if keys.isEmpty then
            Some(wvlet.lang.model.expr.FalseLiteral(q.span))
          else
            filter
        )
      )
      val positions = k
        .keyNames
        .map(n => result.schema.fields.indexWhere(_.name.equalsIgnoreCase(n)))
      val fresh  = KeyedChange.ofKeys(ZSet.rowsOf(result.batches).toSeq, positions, keySet)
      val stored = KeyedChange.ofKeys(old, positions, keySet)

      // Merge an insert-only change of aggregates that merge into the stored rows
      c("merged") match
        case _: JSONNull =>
        case merged      =>
          val kinds    = k.merges.getOrElse(fail(s"No merge for ${query}"))
          val partials = terms(q, "plus", changed)
          val keysOf   = KeyedChange.keysOf(partials, positions).toSet
          sorted(
            KeyedChange.merge(kinds, KeyedChange.ofKeys(old, positions, keysOf), partials)
          ) shouldBe sorted(rows(merged))
      ZSet.consolidate(fresh.iterator, stored.iterator)
    }

  private val cases = arr(fixture("cases")).map(obj)

  test("the fixture has traces") {
    cases.size shouldBe 150
    arr(fixture("keyed")).size shouldBe 6
    arr(fixture("window")).size shouldBe 18
    arr(fixture("changesets")).size shouldBe 7
  }

  // The changes of an L-Store table between versions: each transaction's file diff against the
  // state the earlier ones left, consolidated and paired by the key c0, as `changes` labels them
  arr(fixture("changesets")).foreach { c =>
    val o    = obj(c)
    val name = str(o("changeset"))
    test(s"label each transaction of ${name} as the model's changes do") {
      val states = arr(o("states")).map(files)
      def txLabeled(before: Seq[(Long, Seq[ZSet.Row])], after: Seq[(Long, Seq[ZSet.Row])]) =
        val diff   = FileDiff.of(before, after)
        val change = ZSet.consolidate(diff.added.iterator.flatten, diff.retired.iterator.flatten)
        ZSet.pairByKey(change, Some(r => IndexedSeq(r(0))))
      val labeled  = states.zip(states.tail).map(txLabeled)
      val expected = arr(o("transactions")).map(t =>
        arr(t).map(x => row(obj(x)("row")) -> str(obj(x)("change")))
      )
      labeled.map(_.map((r, k) => show(r) -> k)) shouldBe
        expected.map(_.map((r, k) => show(r) -> k))
      val net = ZSet.consolidate(
        FileDiff.of(states.head, states.last).added.iterator.flatten,
        FileDiff.of(states.head, states.last).retired.iterator.flatten
      )
      net.map((r, w) => show(r) -> w) shouldBe
        arr(o("net")).map(x => show(row(obj(x)("row"))) -> long(obj(x)("weight")))
    }
  }

  test("should replay every delete-file changeset case") {
    arr(fixture("deleteChangesets")).size shouldBe 7
  }

  // The changes of an L-Store table with delete files: each transaction's added and retired data
  // files under the delete files on their side, and the rows of kept files the delete files newly
  // hide or un-hide, read with the filters `changes` reads them with
  arr(fixture("deleteChangesets")).foreach { c =>
    import wvlet.lang.engine.catalog.lstore.*
    import wvlet.lang.engine.vector.Batch
    import wvlet.lang.engine.vector.Vec
    import wvlet.lang.lstore.LogValue
    val o    = obj(c)
    val name = str(o("changeset"))
    test(s"label each transaction of ${name} with delete files as the model's layerChange does") {
      def stats(ks: Seq[Long]) =
        if ks.isEmpty then
          Nil
        else
          Seq(ColumnStats(0, LogValue.LongValue(ks.min), LogValue.LongValue(ks.max), 0))
      val rowsOf = scala.collection.mutable.Map.empty[String, Seq[ZSet.Row]]
      val keysOf = scala.collection.mutable.Map.empty[String, Set[Any]]
      type Layer = (Seq[(FileId, PartitionRow)], Seq[(FileId, PartitionRow)])
      val layers: Seq[Layer] = arr(o("layers")).map { l =>
        val lo    = obj(l)
        val files = arr(lo("files")).map { f =>
          val fo   = obj(f)
          val id   = long(fo("id"))
          val rs   = rows(fo("rows"))
          val path = s"f${id}"
          rowsOf(path) = rs
          FileId(id, 0, 0, 0) ->
            PartitionRow(
              DataFile(path, rs.size, 1, stats(rs.map(_(0).asInstanceOf[Long]))),
              1,
              since = Some(long(fo("since")))
            )
        }
        val dels = arr(lo("dels")).map { d =>
          val dobj = obj(d)
          val seq  = long(dobj("seq"))
          val ks   = arr(dobj("keys")).map(long)
          val path = s"d${seq}"
          keysOf(path) = ks.toSet
          FileId(seq, 0, 1, 0) ->
            PartitionRow(DataFile(path, ks.size, 1, stats(ks)), 1, keys = Seq(0))
        }
        (files, dels)
      }
      def applied(dels: Seq[(FileId, PartitionRow)], fp: (FileId, PartitionRow)) =
        val ds = LogDeletes.applying(fp._1, fp._2, dels, pruning = true)
        AppliedDeletes(
          Option
            .when(ds.nonEmpty)(
              Seq("c0") ->
                ds.map { (_, dp) =>
                  val set = java.util.HashSet[Any]()
                  keysOf(dp.file.path).foreach(set.add)
                  DeleteKeys(Seq("c0"), BoxedKeys(set))
                }
            )
            .toSeq
        )
      def read(fp: (FileId, PartitionRow), filter: RowFilter): Seq[ZSet.Row] =
        val rs = rowsOf(fp._2.file.path)
        val b  = Batch(
          Array(
            Vec.fromValues(PType.Int64, rs.map(_(0))),
            Vec.fromValues(PType.Int64, rs.map(_(1)))
          ),
          rs.size
        )
        ZSet.rowsOf(Seq(b.filter(filter.kept(b, Seq("c0", "c1"))))).toSeq
      def change(a: Layer, b: Layer) =
        val t       = LogTableChanges.netFiles(a._1, a._2, b._1, b._2, pruning = true)
        val inserts =
          t.added.flatMap(fp => read(fp, applied(t.afterDels, fp))) ++
            t.toggled
              .flatMap(fp =>
                read(fp, ToggledRows(applied(t.beforeDels, fp), applied(t.afterDels, fp), false))
              )
        val deletes =
          t.retired.flatMap(fp => read(fp, applied(t.beforeDels, fp))) ++
            t.toggled
              .flatMap(fp =>
                read(fp, ToggledRows(applied(t.beforeDels, fp), applied(t.afterDels, fp), true))
              )
        ZSet.consolidate(inserts.iterator, deletes.iterator)
      val labeled = layers
        .zip(layers.tail)
        .map((a, b) => ZSet.pairByKey(change(a, b), Some(r => IndexedSeq(r(0)))))
      val expected = arr(o("transactions")).map(t =>
        arr(t).map(x => row(obj(x)("row")) -> str(obj(x)("change")))
      )
      labeled.map(_.map((r, k) => show(r) -> k).sorted) shouldBe
        expected.map(_.map((r, k) => show(r) -> k).sorted)
      change(layers.head, layers.last).map((r, w) => show(r) -> w).sorted shouldBe
        arr(o("net")).map(x => show(row(obj(x)("row"))) -> long(obj(x)("weight"))).sorted
    }
  }

  test("should replay every schema changeset case") {
    arr(fixture("schemaChangesets")).size shouldBe 6
  }

  // The changes of an L-Store table across schema changes: every file read in the last schema
  // version's columns by the engine's column map, a column its version lacks reading as NULL, then
  // diffed, consolidated, and paired by the first column as `changes` labels them
  arr(fixture("schemaChangesets")).foreach { c =>
    import wvlet.lang.engine.catalog.lstore.LogColumn
    import wvlet.lang.engine.catalog.lstore.LogTable
    import wvlet.lang.engine.catalog.lstore.ParquetLogFiles
    import wvlet.uni.cloud.parquet.ParquetSchema
    import wvlet.uni.cloud.parquet.ParquetType
    val o    = obj(c)
    val name = str(o("changeset"))
    test(s"label each transaction of ${name} read in the last schema by column id") {
      val versions = arr(o("versions")).map(v =>
        arr(v).map { x =>
          val xo = obj(x)
          LogColumn(long(xo("id")).toInt, str(xo("name")), "bigint")
        }
      )
      val target                                               = versions.last
      def read(version: Int, rs: Seq[ZSet.Row]): Seq[ZSet.Row] =
        val cols  = versions(version)
        val names =
          cols.foldLeft(ParquetSchema.builder())((b, col) =>
            b.optional(col.name, ParquetType.INT64)
          )
        val file = DataFileWriter.withFieldIds(
          names.build(),
          cols.map(c => LogTable.fieldIdOf(c.id))
        )
        val map = ParquetLogFiles.columnMap(target, "data/a.parquet", file)
        rs.map(r =>
          target
            .map(t => map.get(t.name).map((f, _) => r(cols.indexWhere(_.name == f))).orNull)
            .toIndexedSeq
        )
      val states = arr(o("states")).map(s =>
        arr(s).map { f =>
          val fo = obj(f)
          long(fo("id")) -> read(long(fo("version")).toInt, rows(fo("rows")))
        }
      )
      def change(before: Seq[(Long, Seq[ZSet.Row])], after: Seq[(Long, Seq[ZSet.Row])]) =
        val diff = FileDiff.of(before, after)
        ZSet.consolidate(diff.added.iterator.flatten, diff.retired.iterator.flatten)
      val labeled = states
        .zip(states.tail)
        .map((b, a) => ZSet.pairByKey(change(b, a), Some(r => IndexedSeq(r(0)))))
      val expected = arr(o("transactions")).map(t =>
        arr(t).map(x => row(obj(x)("row")) -> str(obj(x)("change")))
      )
      labeled.map(_.map((r, k) => show(r) -> k)) shouldBe
        expected.map(_.map((r, k) => show(r) -> k))
      change(states.head, states.last).map((r, w) => show(r) -> w) shouldBe
        arr(o("net")).map(x => show(row(obj(x)("row"))) -> long(obj(x)("weight")))
    }
  }

  cases.foreach { c =>
    val change = str(c("change"))
    val query  = str(c("query"))
    test(s"apply the change of ${query} after ${change} as a full rebuild would") {
      // The file diff of each source, and its old and new versions
      val changed =
        Seq("s0", "s1")
          .filter { s =>
            val src  = obj(c(s))
            val diff = FileDiff.of(
              files(src("before")).map(f => f._1 -> f),
              files(src("after")).map(f => f._1 -> f)
            )
            diff.retired.map(_._1) shouldBe arr(src("retired")).map(long)
            diff.added.map(_._1) shouldBe arr(src("added")).map(long)
            def table(side: String, fs: Seq[(Long, Seq[ZSet.Row])]) = engine
              .catalog
              .register(
                MemTable(s"${s}_${side}", schema, Seq(ZSet.batchOf(schema, fs.flatMap(_._2))))
              )
            table("plus", diff.added)
            table("minus", diff.retired)
            table("old", files(src("before")))
            table("new", files(src("after")))
            table("none", Nil)
            !diff.isEmpty
          }
          .toSet

      // The delta plan over the inserted and the deleted rows, with the rows both share cancelled
      val delta =
        aggQueries.get(query) match
          case Some(sql) =>
            aggregationDelta(sql, changed, rows(c("old")), c)
          case None =>
            val sql = queries(query)
            ZSet.consolidate(
              run(sql, "plus", changed).iterator,
              run(sql, "minus", changed).iterator
            )
      val expected = arr(c("delta")).map { e =>
        val o = obj(e)
        show(row(o("row"))) -> long(o("weight"))
      }
      delta.map((r, w) => show(r) -> w).sorted shouldBe expected.sorted

      // The apply to the model's table files, and to a table missing a row
      def applied(target: Seq[Seq[ZSet.Row]]): Option[Seq[ZSet.Row]] =
        val deletes = RowDeletes(delta.filter(_._2 < 0).map((r, w) => r -> -w))
        val kept    = target.map(f => deletes.deleteFrom(f.toIndexedSeq).fold(f)(_.map(f)))
        Option.when(deletes.isDone)(kept.flatten ++ ZSet.copiesOf(delta.filter(_._2 > 0)))
      def expectedOf(v: JSONValue): Option[Seq[String]] =
        v match
          case JSONString("fail") =>
            None
          case other =>
            Some(sorted(rows(other)))
      applied(arr(c("target")).map(rows)).map(sorted) shouldBe expectedOf(c("applied"))
      applied(Seq(rows(c("broken_target")))).map(sorted) shouldBe expectedOf(c("broken_applied"))
      // An incremental refresh equals a full rebuild
      expectedOf(c("applied")) shouldBe Some(sorted(rows(c("new"))))
    }
  }

  arr(fixture("keyed"))
    .map(obj)
    .foreach { c =>
      val name = str(c("keyed"))
      test(s"apply a change by key: ${name}") {
        // The stored rows split into two files, as a table of several files is read file by file
        val stored   = rows(c("stored"))
        val files    = Seq(stored.take(stored.size / 2), stored.drop(stored.size / 2))
        val inserts  = rows(c("inserts"))
        val apply    = KeyedDeletes(IndexedSeq(0), rows(c("deletes")), inserts)
        val kept     = files.map(f => apply.deleteFrom(f.toIndexedSeq).fold(f)(_.map(f)))
        val applied  = Option.when(apply.failure.isEmpty)(sorted(kept.flatten ++ inserts))
        val expected =
          c("applied") match
            case JSONString("fail") =>
              None
            case other =>
              Some(sorted(rows(other)))
        applied shouldBe expected
      }
    }

  private val windowQueries = Map(
    "window_filter"    -> "select c0, c1 from s0 where c0 > extract(day from now())",
    "window_join_side" ->
      "select s0.c1 as c0, s1.c0 as c1 from (select c0, c1 from s0 where c0 > extract(day from now())) as s0 join s1 on s0.c0 = s1.c1",
    "window_over_join" ->
      "select s0.c1 as c0, s1.c0 as c1 from s0 join s1 on s0.c0 = s1.c1 where s0.c0 > extract(day from now())",
    "window_union" ->
      "select c0, c1 from s0 where c0 > extract(day from now()) union all select c0, c1 from s1",
    "window_left_side" ->
      "select s0.c1 as c0, s1.c0 as c1 from (select c0, c1 from s0 where c0 > extract(day from now())) as s0 left join s1 on s0.c0 = s1.c1",
    "window_over_left_join" ->
      "select s0.c1 as c0, s1.c0 as c1 from s0 left join s1 on s0.c0 = s1.c1 where s0.c0 > extract(day from now())"
  )

  // A day of January 2026, in epoch microseconds
  private def januaryMicros(day: Long): Long =
    java.time.LocalDate.of(2026, 1, day.toInt).toEpochDay * 86400L * 1000000L

  arr(fixture("window"))
    .map(obj)
    .foreach { c =>
      val name             = str(c("window"))
      val (oldDay, newDay) = (long(c("old")), long(c("new")))
      test(s"move the time window of ${name} from day ${oldDay} to ${newDay}") {
        Seq("s0", "s1").foreach { s =>
          engine
            .catalog
            .register(MemTable(s"${s}_old", schema, Seq(ZSet.batchOf(schema, rows(c(s))))))
          engine.catalog.register(MemTable(s"${s}_none", schema, Seq(ZSet.batchOf(schema, Nil))))
        }
        val oldTime = GenericLiteral(
          DataType.TimestampType(DataType.TimestampField.TIMESTAMP, withTimeZone = true),
          SingleQuoteString(ValueOps.formatTimestampTz(januaryMicros(oldDay)), NoSpan),
          NoSpan
        )
        def side(plus: Boolean): Seq[ZSet.Row] =
          compiled(windowQueries(name)) { q =>
            ContextWindow
              .terms(q, _ => oldTime, plus, n => Some(s"${n}_old"), n => Some(s"${n}_none"))
              .flatMap(t => QueryClock.at(januaryMicros(newDay))(ZSet.rowsOf(execute(t).batches)))
          }
        val delta    = ZSet.consolidate(side(true).iterator, side(false).iterator)
        val expected = arr(c("delta")).map { e =>
          val o = obj(e)
          show(row(o("row"))) -> long(o("weight"))
        }
        delta.map((r, w) => show(r) -> w).sorted shouldBe expected.sorted
      }
    }

end IncrementalConformanceTest
