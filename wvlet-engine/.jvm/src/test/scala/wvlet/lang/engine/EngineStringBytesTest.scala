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
import wvlet.lang.engine.exec.DistinctOp
import wvlet.lang.engine.exec.HashAggOp
import wvlet.lang.engine.exec.HashJoinOp
import wvlet.lang.engine.exec.Operator
import wvlet.lang.engine.exec.PartitionedAggOp
import wvlet.lang.engine.exec.ProjectOp
import wvlet.lang.engine.exec.FilterOp
import wvlet.lang.engine.expr.AsciiByteReaders
import wvlet.lang.engine.expr.CastExpr
import wvlet.lang.engine.expr.InList
import wvlet.lang.engine.expr.RowFn
import wvlet.lang.engine.expr.VExpr
import wvlet.lang.engine.generated.DuckDB
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.StrVec
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

import java.nio.file.Files
import scala.util.Using

/**
  * `integer_text_bytes` writes integer casts to string as ASCII bytes, `string_key_bytes` groups
  * and joins such keys by their bytes, `ascii_byte_readers` reads lengths, digests and IN lists
  * from the bytes, and `string_write_bytes` writes them to files as their bytes; every combination
  * returns the same rows. The expression kernels apply only with `compiled_exprs` off, which
  * computes these casts and calls in byte registers otherwise
  */
class EngineStringBytesTest extends UniTest:
  private val options = OptimizerOptions()
    .withValidatePlans(true)
    .withDisabled(Optimization.CompiledExprs)

  private val on        = WvletEngine(optimizer = options)
  private val noText    = on.withOptimizer(options.withDisabled(Optimization.IntegerTextBytes))
  private val noKeys    = on.withOptimizer(options.withDisabled(Optimization.StringKeyBytes))
  private val noReaders = on.withOptimizer(options.withDisabled(Optimization.AsciiByteReaders))
  private val noWrite   = on.withOptimizer(options.withDisabled(Optimization.StringWriteBytes))
  private val neither   = on.withOptimizer(
    options
      .withDisabled(Optimization.IntegerTextBytes)
      .withDisabled(Optimization.StringKeyBytes)
      .withDisabled(Optimization.AsciiByteReaders)
  )

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  /** The keys as table `t` with columns `id`, `k` (BIGINT), and `i`, suffixed by `x` */
  private def keys(t: String, x: String = ""): String =
    s"""from [
       |  [1, 10, 7], [2, -3, -3], [3, null, null], [4, 10, 7], [5, 9223372036854775807, 0],
       |  [6, -9223372036854775808, 2147483647], [7, 0, -2147483648], [8, -3, 7]
       |] as ${t}(id${x}, k0${x}, i${x})
       |add k0${x}::long as k${x}""".stripMargin

  private val queries = Seq(
    s"""${keys("t")}
       |add k::string as s
       |agg _.count as n, s.count as c""".stripMargin,
    s"""${keys("t")}
       |group by k::string as s
       |agg _.count as n
       |order by s""".stripMargin,
    s"""${keys("t")}
       |group by s = k::string, j = i::string
       |agg _.count as n
       |order by s, j""".stripMargin,
    s"""${keys("t")}
       |add k::string as s
       |where s = '10' or s = '-9223372036854775808'
       |select id, s
       |order by id""".stripMargin,
    s"""${keys("t")}
       |add k::string as s
       |where s != '-3'
       |select id, s, s.to_utf8 as b
       |order by id""".stripMargin,
    // A computed key on one side meets literal strings on the other
    s"""${keys("t")}
       |add k::string as s
       |join [['10', 'ten'], ['-3', 'minus three'], ['日本', 'x'], ['0', 'zero']] as u(us, name)
       |  on s = us
       |select id, s, name
       |order by id""".stripMargin,
    // Computed keys on both sides
    s"""${keys("t")}
       |add k::string as s
       |join {
       |  ${keys("t2", "2")}
       |  add i2::string as s2
       |}
       |on s = s2
       |select id, id2, s
       |order by id, id2""".stripMargin,
    s"""${keys("t")}
       |select distinct k::string as s
       |order by s""".stripMargin,
    s"""${keys("t")}
       |add k::string as s
       |select id, s.length as l, s.octet_length as o, s.sha256 as h, s.md5 as m, s.sha1 as h1
       |order by id""".stripMargin,
    s"""${keys("t")}
       |add k::string as s
       |where s in ('10', '-3', '日本', '9223372036854775807')
       |select id, s
       |order by id""".stripMargin,
    s"""${keys("t")}
       |add k::string as s
       |select id, s not in ('10', '0') as a, s in ('-3', null) as b
       |order by id""".stripMargin
  )

  private def relation(query: String): (Relation, Context) =
    val unit = CompilationUnit.fromWvletString(query)
    val r    = compiler.compileSingleUnit(unit)
    val q    = queryOf(unit.executionPlan).getOrElse(fail(s"No query in ${query}"))
    (q, r.context)

  private def queryOf(e: ExecutionPlan): Option[Relation] =
    e match
      case ExecuteQuery(q: Relation) =>
        Some(q)
      case ExecuteTasks(ts) =>
        ts.iterator.flatMap(queryOf).nextOption()
      case _ =>
        None

  private def rows(e: WvletEngine, query: String): Seq[String] =
    val (q, ctx)  = relation(query)
    given Context = ctx
    e.execute(q).rows.map(_.mkString(",")).toSeq

  private def physical(e: WvletEngine, query: String): Operator =
    val (q, ctx)  = relation(query)
    given Context = ctx
    e.physicalPlan(GenSQL.expand(q, ctx))

  private def operators(op: Operator): Seq[Operator] = op +: op.children.flatMap(operators)

  /** The casts to string of the physical plan's projections */
  private def casts(op: Operator): Seq[CastExpr] =
    def in(x: VExpr): Seq[CastExpr] =
      (
        x match
          case c: CastExpr =>
            Seq(c)
          case _ =>
            Nil
      ) ++ x.children.flatMap(in)
    operators(op).flatMap {
      case p: ProjectOp =>
        p.exprs.flatMap(in)
      case _ =>
        Nil
    }

  test("return the same rows with each toggle on or off") {
    queries.foreach { q =>
      val expected = rows(neither, q)
      expected.nonEmpty shouldBe true
      rows(on, q) shouldBe expected
      rows(noText, q) shouldBe expected
      rows(noKeys, q) shouldBe expected
      rows(noReaders, q) shouldBe expected
    }
  }

  test("write integer casts as bytes only with integer_text_bytes") {
    val q  = queries.head
    val cs = casts(physical(on, q))
    cs.nonEmpty shouldBe true
    cs.filter(_.child.ptype == PType.Int64).nonEmpty shouldBe true
    cs.filter(_.child.ptype == PType.Int64).forall(_.textBytes) shouldBe true
    casts(physical(noText, q)).exists(_.textBytes) shouldBe false
  }

  test("reach the parts of a parallel DISTINCT when string_key_bytes is off") {
    val file = Files.createTempFile("distinct", ".parquet")
    try
      Using.resource(DuckDB.connect()) { conn =>
        DuckDB.execute(
          conn,
          s"copy (select (i % 1000)::varchar as s from range(300000) t(i)) to '${file}' (format parquet, row_group_size 50000)"
        )
      }
      // The children of a parallel scan are built as each of its parts is
      def partFlags(e: WvletEngine): Seq[Boolean] = operators(
        physical(e, s"from '${file}'\nselect s\ndedup")
      ).collect { case a: HashAggOp =>
        a.stringKeyBytes
      }
      partFlags(on).contains(true) shouldBe true
      partFlags(noKeys).nonEmpty shouldBe true
      partFlags(noKeys).contains(true) shouldBe false
    finally
      Files.deleteIfExists(file)
  }

  test("group and join by key bytes only with string_key_bytes") {
    def aggFlags(e: WvletEngine, q: String): Seq[Boolean] = operators(physical(e, q)).collect {
      case a: HashAggOp =>
        a.stringKeyBytes
      case a: PartitionedAggOp =>
        a.stringKeyBytes
      case d: DistinctOp =>
        d.stringKeyBytes
    }
    def joinFlags(e: WvletEngine, q: String): Seq[Boolean] = operators(physical(e, q)).collect {
      case j: HashJoinOp =>
        j.joinBuild.stringKeyBytes
    }
    val group = queries(1)
    val join  = queries(5)
    aggFlags(on, group).nonEmpty shouldBe true
    aggFlags(on, group).forall(identity) shouldBe true
    aggFlags(noKeys, group).exists(identity) shouldBe false
    joinFlags(on, join).nonEmpty shouldBe true
    joinFlags(on, join).forall(identity) shouldBe true
    joinFlags(noKeys, join).exists(identity) shouldBe false
  }

  test("read lengths, digests and IN lists by bytes only with ascii_byte_readers") {
    def exprs(op: Operator): Seq[VExpr] =
      def all(x: VExpr): Seq[VExpr] = x +: x.children.flatMap(all)
      operators(op).flatMap {
        case p: ProjectOp =>
          p.exprs.flatMap(all)
        case f: FilterOp =>
          all(f.cond)
        case _ =>
          Nil
      }
    def kernels(e: WvletEngine, q: String): Seq[String] = exprs(physical(e, q)).collect {
      case r: RowFn if r.f.isInstanceOf[AsciiByteReaders.Kernel] =>
        r.name
    }
    def inLists(e: WvletEngine, q: String): Seq[Boolean] = exprs(physical(e, q)).collect {
      case x: InList =>
        x.asciiBytes
    }
    val calls = queries(8)
    kernels(on, calls).toSet shouldBe Set("length", "strlen", "sha256", "md5", "sha1")
    kernels(noReaders, calls) shouldBe Nil
    val in = queries(9)
    inLists(on, in).nonEmpty shouldBe true
    inLists(on, in).forall(identity) shouldBe true
    inLists(noReaders, in).exists(identity) shouldBe false
  }

  // Saves of computed strings: in order (the bytes as they are), reordered and filtered (views)
  private val saves = Seq(
    s"""${keys("t")}
       |select id, k::string as s, i::string as si""".stripMargin,
    s"""${keys("t")}
       |add k::string as s, i::string as si
       |where id != 2
       |order by s desc, id
       |select id, s, si""".stripMargin
  )

  private def save(e: WvletEngine, query: String, path: String): Unit =
    val (q, ctx)  = relation(query)
    given Context = ctx
    TableWriter(e, _ => None).saveToFile(path, q)

  test("save the same Parquet file with string_write_bytes on or off") {
    val dir = java.nio.file.Files.createDirectories(java.nio.file.Path.of("target/string-write"))
    saves
      .zipWithIndex
      .foreach { (q, i) =>
        val withBytes   = dir.resolve(s"bytes-${i}.parquet").toString
        val withStrings = dir.resolve(s"strings-${i}.parquet").toString
        save(on, q, withBytes)
        save(noWrite, q, withStrings)
        val read =
          ParquetSource(withBytes, withBytes)
            .scan(ScanSpec())
            .flatMap(b => Iterator.range(0, b.size).map(r => b.row(r).mkString(",")))
            .toSeq
        read shouldBe rows(neither, q)
        java
          .util
          .Arrays
          .equals(
            java.nio.file.Files.readAllBytes(java.nio.file.Path.of(withBytes)),
            java.nio.file.Files.readAllBytes(java.nio.file.Path.of(withStrings))
          ) shouldBe true
      }
  }

  test("hand writers the bytes only with string_write_bytes") {
    def held(e: WvletEngine): Seq[Boolean] =
      val (q, ctx)  = relation(saves.head)
      given Context = ctx
      TableWriter(e, _ => None)
        .written(e.execute(q).batches)
        .flatMap(
          _.columns
            .collect { case s: StrVec =>
              s.holdsBytes
            }
        )
    held(on).nonEmpty shouldBe true
    held(on).forall(identity) shouldBe true
    held(noWrite).exists(identity) shouldBe false
  }

end EngineStringBytesTest
