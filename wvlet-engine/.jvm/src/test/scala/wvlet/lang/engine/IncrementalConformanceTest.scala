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
import wvlet.lang.compiler.pipeline.IncrementalDelta
import wvlet.lang.engine.catalog.MemTable
import wvlet.lang.engine.incremental.FileDiff
import wvlet.lang.engine.incremental.RowDeletes
import wvlet.lang.engine.incremental.ZSet
import wvlet.lang.engine.vector.Field
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.Schema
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
  * exported by `lake exe incremental-traces`). The model proves that a linear query over the file
  * diff of its sources, applied to the model's table by whole-row match, equals a full rebuild. For
  * each traced source change and query, this test takes the file diff with [[FileDiff]], runs the
  * delta plan ([[IncrementalDelta.substitute]]) over the added and the retired rows on the engine,
  * cancels them with [[ZSet.consolidate]], and applies the change to the model's table files with
  * [[RowDeletes]]: each step must match the model, a failed apply included.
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
      "select c0, c1 from s0 where c1 is not null union all select c1 as c0, c0 as c1 from s1"
  )

  // Runs the query with each source scan replaced by table <source>_<side>
  private def run(query: String, side: String): Seq[ZSet.Row] =
    val unit      = CompilationUnit.fromSqlString(query)
    val result    = compiler.compileSingleUnit(unit)
    given Context = result.context
    val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${query}"))
    val delta     = IncrementalDelta.substitute(q, name => Some(s"${name}_${side}"))
    ZSet.rowsOf(engine.execute(GenSQL.expand(delta, summon[Context])).batches).toSeq

  private val cases = arr(fixture("cases")).map(obj)

  test("the fixture has traces") {
    cases.size shouldBe 20
  }

  cases.foreach { c =>
    val change = str(c("change"))
    val query  = str(c("query"))
    test(s"apply the change of ${query} after ${change} as a full rebuild would") {
      // The file diff of each source
      Seq("s0", "s1").foreach { s =>
        val src  = obj(c(s))
        val diff = FileDiff.of(
          files(src("before")).map(f => f._1 -> f),
          files(src("after")).map(f => f._1 -> f)
        )
        diff.retired.map(_._1) shouldBe arr(src("retired")).map(long)
        diff.added.map(_._1) shouldBe arr(src("added")).map(long)
        def table(side: String, fs: Seq[(Long, Seq[ZSet.Row])]) = engine
          .catalog
          .register(MemTable(s"${s}_${side}", schema, Seq(ZSet.batchOf(schema, fs.flatMap(_._2)))))
        table("plus", diff.added)
        table("minus", diff.retired)
      }

      // The delta plan over the inserted and the deleted rows, with the rows both share cancelled
      val sql      = queries(query)
      val delta    = ZSet.consolidate(run(sql, "plus").iterator, run(sql, "minus").iterator)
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

end IncrementalConformanceTest
