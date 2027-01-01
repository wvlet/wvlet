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

import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.catalog.lstore.*
import wvlet.lang.engine.exec.NearestIndexOp
import wvlet.lang.engine.exec.Operator
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.index.VectorMetric
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

import java.util.concurrent.atomic.AtomicInteger

/** `nearest` on a cluster, whose tasks search the vector indexes of whole files */
class VectorIndexClusterTest extends UniTest:
  import TableIndexHistory.*

  private val vectors   = PType.ListT(PType.Float64)
  private val schema    = Schema(IndexedSeq(Field("id", PType.Int64), Field("v", vectors)))
  private val dimension = 4
  private val compiler  = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
  private val options   = OptimizerOptions().withValidatePlans(true)

  private class VectorHistory(seed: Int) extends TableIndexHistory(VectorIndexes, schema, seed):
    protected def isIndexable(f: Field): Boolean   = f.ptype == vectors
    protected def addedColumn(name: String): Field = Field(name, vectors)
    protected def value(f: Field): Any             =
      random.nextInt(10) match
        case 0 =>
          null
        case 1 =>
          Seq.fill(dimension)(0.0)
        case _ =>
          Seq.fill(dimension)(random.nextGaussian())

    protected def create(table: String, columns: Seq[String]): Unit = w.createVectorIndex(
      table,
      columns(random.nextInt(columns.size)),
      VectorMetric.values(random.nextInt(VectorMetric.values.length))
    )

  private def parsed(query: String): (Relation, Context) = compiler.synchronized {
    val unit = CompilationUnit.fromWvletString(query)
    val r    = compiler.compileSingleUnit(unit)
    if r.hasFailures then
      throw r.failureException
    given Context = r.context
    (GenSQL.expand(EngineTPCHBench.queryOf(unit).get, r.context), r.context)
  }

  private def engineOf(w: LogWarehouse, o: OptimizerOptions): WvletEngine =
    val e = WvletEngine(optimizer = o)
    LogTpchTables.register(e, w)
    e

  private def withCluster[A](e: WvletEngine, tasks: Int)(f: LocalCluster => A): A =
    val c = LocalCluster(e, ClusterOptions().withWorkers(2).withTasks(tasks))
    try f(c)
    finally c.close()

  private def run(e: WvletEngine, query: String): Seq[Seq[Any]] =
    val (q, ctx)  = parsed(query)
    given Context = ctx
    e.execute(q).rows.map(_.toSeq).toSeq

  private def nested(op: Operator): Seq[Operator] = op +: op.children.flatMap(nested)

  /** The files whose index each task of the query's scan searches */
  private def indexSearches(e: WvletEngine, c: LocalCluster, query: String): Seq[String] =
    val (q, ctx)  = parsed(query)
    given Context = ctx
    val plan      = c.prepare(e.runtimePlan(q))
    for
      (stage, i) <- plan.stages.stages.zipWithIndex
      if stage.inputs.isEmpty
      task <- 0 until stage.tasks
      slice = TaskSlice(task, stage.tasks, Map.empty, null, () => ())
      bound = TaskBinder.bind(FragmentCodec.decode(plan.fragments(i)), slice)
      op <- nested(e.fragmentOperator(bound)).collect { case n: NearestIndexOp =>
        n
      }
    yield op.explain(0)

  private def filesIn(s: TableSource): Seq[String] =
    s match
      case t: LogTable =>
        t.logFiles.map(_.path)
      case t: DeletedLogTable =>
        t.parts.map(_.filePath)
      case _ =>
        Nil

  private def rowsIn(s: TableSource): Long =
    s match
      case t: LogTable =>
        t.logFiles.map(_.rows).sum
      case other =>
        fail(s"Not a table of whole files: ${other}")

  private def numbered(ids: Range): Seq[Batch] = batch(
    schema,
    ids.map(i => Seq(i.toLong, Seq.tabulate(dimension)(d => math.sin(i * (d + 1.7)))))
  )

  private def indexed(files: Int): LogWarehouse =
    val w = newWarehouse()
    w.replace("t", schema, numbered(0 until 100))
    (1 until files).foreach(f => w.append("t", schema, numbered(f * 100 until (f + 1) * 100)))
    w.createVectorIndex("t", "v", VectorMetric.Cosine)
    w.refresh()
    w

  private val near = "apply nearest(v, [0.1, 0.9, -0.3, 0.2], 7)"

  test("should search the index of each file in one task") {
    val w = indexed(5)
    val e = engineOf(w, options)
    withCluster(e, 3) { c =>
      for q <- Seq(s"from t\n${near}", s"from t\nwhere id % 3 = 1\nselect v, id as n\n${near}") do
        val found = indexSearches(e, c, q)
        debug(found.mkString("\n"))
        found.size shouldBe 3
        found.flatMap("index files=(\\d+)".r.findFirstMatchIn(_).map(_.group(1).toInt)).sum shouldBe
          5
        run(e.withAccelerator(ClusterAccelerator(c)), q) shouldBe run(e, q)
      // Other metrics, exact searches, and larger k compare all rows
      for q <- Seq(
          "from t\napply nearest(v, [0.1, 0.9, -0.3, 0.2], 7, metric = 'euclidean')",
          "from t\napply nearest(v, [0.1, 0.9, -0.3, 0.2], 7, exact = true)",
          "from t\napply nearest(v, [0.1, 0.9, -0.3, 0.2], 1001)"
        )
      do
        indexSearches(e, c, q) shouldBe Nil
        // As text, as the distance of a vector of zeros is NaN
        def rows(e: WvletEngine) = run(e, s"${q}\nselect id, distance").map(_.toString)
        rows(e.withAccelerator(ClusterAccelerator(c))) shouldBe rows(e)
    }
    for t <- Seq(
        Optimization.DistributedNearestIndex,
        Optimization.DistributedPartialLimits,
        Optimization.NearestVectorIndex
      )
    do
      val off = engineOf(w, options.withDisabled(t))
      withCluster(off, 3)(c => indexSearches(off, c, s"from t\n${near}") shouldBe Nil)
  }

  test("should give every file to one task, with about as many rows for each") {
    val w = indexed(5)
    for tasks <- 1 to 7 do
      val t     = w.table("t")
      val files = (0 until tasks).map(i => SegmentLookup.filesOfTask(t, i, tasks).get)
      files.flatMap(filesIn).sorted shouldBe filesIn(t).sorted
      val sizes = files.map(filesIn(_).size)
      (sizes.max - sizes.min <= 1) shouldBe true
    // Rows count, not files
    w.replace("u", schema, numbered(0 until 400))
    (4 until 8).foreach(f => w.append("u", schema, numbered(f * 100 until (f + 1) * 100)))
    val u = w.table("u")
    (0 until 2).map(i => SegmentLookup.filesOfTask(u, i, 2).get).map(rowsIn) shouldBe
      Seq(400L, 400L)
  }

  test("should not mark a search of indexes as replayable") {
    val e         = engineOf(indexed(3), options)
    val (q, ctx)  = parsed(s"from t\n${near}")
    given Context = ctx
    withCluster(e, 2)(c => c.prepare(e.runtimePlan(q)).stages.stages.head.replayable shouldBe false)
  }

  test("should return live rows at their distances, k of them, over random histories") {
    val searched = AtomicInteger()
    val byIndex  = AtomicInteger()
    replay(seeds)(VectorHistory(_)) { (h, at) =>
      if h.random.nextInt(5) == 0 then
        val table = h.tables.toSeq.sorted.apply(h.random.nextInt(h.tables.size))
        val v     = h.w.catalog.latest
        val id    = v.tableId(table).get
        for
          s      <- VectorIndexes.of(v.table(id).get.properties, v.schema(id))
          column <- v.schema(id).toMap.get(s.columnId)
        do
          val e      = engineOf(h.w, options)
          val target = Seq.fill(dimension)(h.random.nextGaussian()).mkString("[", ", ", "]")
          val k      = 1 + h.random.nextInt(8)
          val filter =
            if h.random.nextBoolean() then
              s"\nwhere id < ${h.random.nextLong(100)}"
            else
              ""
          def query(k: Int, args: String) =
            s"from ${table}${filter}\napply nearest(${column.name}, ${target}, ${k}, metric = '${s
                .metric
                .name}'${args})\nselect id, distance"
          withCluster(e, 1 + h.random.nextInt(4)) { c =>
            byIndex.addAndGet(indexSearches(e, c, query(k, "")).size)
            val found = run(e.withAccelerator(ClusterAccelerator(c)), query(k, ""))
            val all   = run(e, query(1000000, ", exact = true"))
            val about = s"${at}: ${query(k, "")}"
            (about, found.size) shouldBe (about, all.size.min(k))
            (about, found.map(_.toString).diff(all.map(_.toString))) shouldBe (about, Nil)
            searched.incrementAndGet()
          }
        end for
      end if
      Set.empty
    }
    debug(s"${searched.get} searches, ${byIndex.get} tasks used an index")
    (searched.get > 2 * seeds.size) shouldBe true
    (byIndex.get > seeds.size) shouldBe true
  }

end VectorIndexClusterTest
