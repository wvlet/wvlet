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
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.query.QueryMetric
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.SpooledResult
import wvlet.lang.engine.TableWriter
import wvlet.lang.engine.TableWriter.ColumnSpec
import wvlet.lang.engine.TableWriter.TableSpec
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.IcebergWarehouse
import wvlet.lang.engine.catalog.IcebergWriter
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.lang.engine.catalog.TableAlteration
import wvlet.lang.engine.catalog.TableFolderMissing
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.exec.Operator
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.engine.vector.*
import wvlet.uni.cloud.iceberg.Iceberg
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.cloud.parquet.ParquetWriteMode
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters.*

/** Tables of an Iceberg warehouse read by cluster workers, at the snapshot a query planned with */
class ClusterWarehouseTablesTest extends UniTest:
  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
  private val PerFile  = 3000

  private val two = Schema(IndexedSeq(Field("id", PType.Int64), Field("v", PType.Int64)))

  // Rows (i, i % 7) for each i
  private def rowsOf(from: Int, until: Int): Seq[Batch] =
    val ids = (from until until).map(_.toLong)
    Seq(
      Batch(
        Array(Vec.fromValues(PType.Int64, ids), Vec.fromValues(PType.Int64, ids.map(_ % 7))),
        ids.size
      )
    )

  private def withDuckDB[A](f: java.sql.Connection => A): A =
    val c = DriverManager.getConnection("jdbc:duckdb:")
    try f(c)
    finally c.close()

  // The rows of the last of `sqls`
  private def duckdb(sqls: String*): Seq[String] = withDuckDB { c =>
    val s = c.createStatement()
    sqls.init.foreach(s.execute)
    val rs = s.executeQuery(sqls.last)
    val n  = rs.getMetaData.getColumnCount
    Iterator
      .continually(rs.next())
      .takeWhile(identity)
      .map(_ => (1 to n).map(rs.getObject(_)).mkString("|"))
      .toVector
      .sorted
  }

  /** The table `t` of three files, for DuckDB to change as a test changes the warehouse's */
  private val duckT =
    s"create table t as select i::bigint as id, (i % 7)::bigint as v from range(${3 *
        PerFile}) r(i)"

  private val base = Files.createTempDirectory("wvlet-cluster-warehouse").toRealPath()

  override def afterAll: Unit = FileSystem.deleteRecursively(IOPath.parse(base.toString))

  private def newWarehouse(): IcebergWarehouse =
    val w = IcebergWarehouse(Files.createTempDirectory(base, "").toString)
    IcebergWriter.write(
      w.pathOf("t"),
      two,
      rowsOf(0, PerFile),
      ParquetWriteMode.ErrorIfExists,
      properties = Map("format-version" -> "2")
    )
    (1 to 2).foreach(i => w.append("t", two, rowsOf(i * PerFile, (i + 1) * PerFile)))
    w

  private def alter(w: IcebergWarehouse, change: TableAlteration): Unit = w.alter(
    "t",
    Seq(change),
    rows = () => Nil
  )

  /** A server's session over `w`, whose queries run on a cluster of three workers */
  private class Session(
      w: IcebergWarehouse,
      o: OptimizerOptions,
      on: LocalCluster => QueryCluster,
      by: QueryCluster => ClusterAccelerator
  ) extends AutoCloseable:
    val cluster = LocalCluster(
      WvletEngine(optimizer = o),
      ClusterOptions().withWorkers(3).withSlots(1).withTasks(3).withHeartbeatMillis(20)
    )

    val engine = WvletEngine(optimizer = o, accelerator = Some(by(on(cluster))))
    // A write reads its own table on the server's engine
    private val base = WvletEngine(optimizer = o, catalog = engine.catalog)
    var placed       = Seq.empty[String]
    var moved        = Seq.empty[String]
    private val see  =
      new QueryProgressMonitor:
        override def engineQueryMoved(placement: String): Unit  = moved :+= placement
        override def engineQueryPlaced(placement: String): Unit = placed :+= placement
        override def reportProgress(metric: QueryMetric): Unit  = ()

    w.tables.foreach(engine.catalog.register)

    private def compiled[A](query: String)(f: Context ?=> wvlet.lang.model.plan.Relation => A): A =
      val unit = CompilationUnit.fromWvletString(query)
      val r    = compiler.compileSingleUnit(unit)
      if r.hasFailures then
        fail(r.failureReport.values.mkString("\n"))
      given Context = r.context.withQueryProgressMonitor(see)
      f(GenSQL.expand(EngineTPCHBench.queryOf(unit).get, summon[Context]))

    /** The plan of `query`, and what runs it */
    def planned[A](query: String)(f: (ClusterPlan, () => Seq[String]) => A): A =
      compiled(query) { q =>
        val plan = cluster.prepare(engine.runtimePlan(q))
        f(plan, () => shown(cluster.execute(plan, ClusterCancel())))
      }

    def run(query: String): Seq[String] =
      compiled(query)(q => engine.execute(q).toExternalRows().map(_.mkString("|")).sorted)

    def save(query: String, to: String): Unit =
      compiled(query)(q => TableWriter(base, _ => Some(w)).saveTo(to, q, writeEngine = engine))

    override def close(): Unit = cluster.close()

  end Session

  private def shown(batches: Seq[Batch]): Seq[String] =
    batches.flatMap(b => (0 until b.size).map(i => b.row(i).toSeq.mkString("|"))).sorted

  private def withSession[A](
      w: IcebergWarehouse,
      o: OptimizerOptions = OptimizerOptions(),
      on: LocalCluster => QueryCluster = identity,
      by: QueryCluster => ClusterAccelerator = ClusterAccelerator(_)
  )(f: Session => A): A =
    val s = Session(w, o, on, by)
    try f(s)
    finally s.close()

  test("should read tables with deletes and changed columns on workers as DuckDB does") {
    val add   = TableAlteration.AddColumn(Field("w", PType.Int64))
    val three = Schema(two.fields :+ Field("w", PType.Int64))
    // Each change of the warehouse's table, with the same one for DuckDB
    val changes: Seq[(String, IcebergWarehouse => Any, Seq[String])] = Seq(
      ("plain", _ => (), Nil),
      (
        "delete files",
        w => Iceberg.deleteRows(w.pathOf("t"), ParquetFilter.col("id") < 5L),
        Seq("delete from t where id < 5")
      ),
      (
        "an added column",
        w =>
          alter(w, add)
          val more = rowsOf(9 * PerFile, 9 * PerFile + 100).head
          w.append("t", three, Seq(Batch(more.columns :+ more.column(1), more.size)))
        ,
        Seq(
          "alter table t add column w bigint",
          s"insert into t select i, i % 7, i % 7 from range(${9 * PerFile}, ${9 * PerFile +
              100}) r(i)"
        )
      ),
      (
        "a renamed column and another of its old name",
        w =>
          alter(w, TableAlteration.RenameColumn("v", "u"))
          alter(w, TableAlteration.AddColumn(Field("v", PType.Int64)))
        ,
        Seq("alter table t rename column v to u", "alter table t add column v bigint")
      ),
      (
        "a dropped column that is added again",
        w =>
          alter(w, TableAlteration.DropColumn("v"))
          alter(w, TableAlteration.AddColumn(Field("v", PType.Int64)))
        ,
        Seq("alter table t drop column v", "alter table t add column v bigint")
      )
    )
    val all = newWarehouse()
    // Deletes, then every other change on top
    val steps = changes(1) +: changes(2) +: changes(3) +: Nil
    val cases =
      changes.map { (kind, change, sql) =>
        val w = newWarehouse()
        change(w)
        (kind, w, sql)
      } :+ {
        steps.foreach(_._2(all))
        ("all of them", all, steps.flatMap(_._3))
      }
    cases.foreach { (kind, w, sql) =>
      withSession(w) { s =>
        Seq(
          "from t"                                          -> "select * from t",
          "from t group by v agg _.count as n, id.sum as s" ->
            "select v, count(*) as n, sum(id)::bigint as s from t group by v",
          "from t where v = 3 or id < 20 select id, v" ->
            "select id, v from t where v = 3 or id < 20",
          "from t as a join t as b on a.id = b.id select a.id, b.v" ->
            "select a.id, b.v from t a join t b on a.id = b.id"
        ).foreach { (query, check) =>
          val clue = s"${kind}: ${query}"
          s.planned(query) { (plan, run) =>
            s"${clue}: ${plan.processBound}" shouldBe s"${clue}: Map()"
            val expected = duckdb((duckT +: sql :+ check)*)
            val found    = run()
            s"${clue}: ${found.size}" shouldBe s"${clue}: ${expected.size}"
            (found == expected, clue) shouldBe (true, clue)
          }
        }
      }
    }
  }

  test("should read partitioned and empty tables, and those of other schemas, on workers") {
    val w = newWarehouse()
    IcebergWriter.write(
      w.pathOf("p"),
      two,
      rowsOf(0, PerFile),
      ParquetWriteMode.ErrorIfExists,
      partitionBy = Seq("v")
    )
    w.create("none", two, Map.empty, replace = false)
    w.createSchema("s2")
    w.replace("s2.t", two, rowsOf(0, 10))
    withSession(w) { s =>
      Seq(
        "from p where v = 3 select id" -> (0 until PerFile).count(_ % 7 == 3),
        "from p"                       -> PerFile,
        "from none"                    -> 0,
        "from s2.t"                    -> 10,
        "from t as t join s2.t as x on t.id = x.id select x.id" -> 10
      ).foreach { (query, rows) =>
        s.planned(query) { (plan, run) =>
          s"${query}: ${plan.processBound}" shouldBe s"${query}: Map()"
          s"${query}: ${run().size}" shouldBe s"${query}: ${rows}"
        }
      }
    }
  }

  test("should read the snapshot of the plan after others change the table") {
    val old = duckdb(duckT, "select id, v from t")
    Seq[(String, IcebergWarehouse => Any)](
      "append"  -> (_.append("t", two, rowsOf(9 * PerFile, 10 * PerFile))),
      "delete"  -> (w => Iceberg.deleteRows(w.pathOf("t"), ParquetFilter.col("id") < 100L)),
      "replace" -> (_.replace("t", two, rowsOf(5, 6))),
      "rename"  -> (
        w =>
          alter(w, TableAlteration.RenameColumn("v", "u"))
          alter(w, TableAlteration.AddColumn(Field("v", PType.Int64)))
      )
    ).foreach { (change, commit) =>
      val w = newWarehouse()
      withSession(w) { s =>
        s.planned("from t select id, v") { (_, run) =>
          commit(w)
          (change, run() == old) shouldBe (change, true)
        }
        // The session's next query reads the table as it is now
        s.planned("from t select id, v") { (plan, run) =>
          plan.processBound shouldBe Map.empty
          (change, run() == old) shouldBe (change, false)
        }
      }
    }
  }

  test("should fail when the planned files are deleted, and not read a table made since") {
    val w = newWarehouse()
    withSession(w) { s =>
      s.planned("from t") { (_, run) =>
        w.drop("t")
        w.replace("t", two, rowsOf(0, 1))
        intercept[WvletLangException](run()).getMessage shouldContain
          "changed while the query was reading it"
      }
    }
  }

  test("should give workers the keys that a table declares") {
    val w = newWarehouse()
    TableWriter(WvletEngine(), _ => Some(w)).createTable(
      "k",
      TableSpec(
        Seq(ColumnSpec("id", PType.Int64), ColumnSpec("d", PType.Int64, default = 1L)),
        Seq(Seq("id"))
      )
    )
    val table = w.table("k")
    table.uniqueKeys shouldBe Seq(Seq("id"))
    val pinned = table.pinned()
    pinned.uniqueKeys shouldBe Seq(Seq("id"))
    pinned.getClass shouldBe classOf[ParquetSource]
    SourceDescriptor.open(pinned.descriptor.get).uniqueKeys shouldBe Seq(Seq("id"))
    // Read again under its name, it is the same source
    w.table("k").pinnedAs(pinned) shouldBeTheSameInstanceAs pinned
  }

  test("should find a conflict of a write on workers with a commit after its query was planned") {
    val w = newWarehouse()
    // Another writer commits once the query's plan is made
    def committing(c: LocalCluster) =
      new Delegate(c):
        override def write(plan: ClusterPlan, write: ClusterWrite, cancel: ClusterCancel): Unit =
          w.append("t", two, rowsOf(9 * PerFile, 10 * PerFile))
          super.write(plan, write, cancel)
    withSession(w, on = committing(_)) { s =>
      intercept[WvletLangException](s.save("from t where id < 10", "t")).getMessage shouldContain
        "changed table t"
      w.table("t").scan(ScanSpec()).map(_.size).sum shouldBe 4 * PerFile
    }
  }

  test("should keep warehouse tables in the server's process without the toggles") {
    val w = newWarehouse()
    Seq(Optimization.DistributedWarehouseTables, Optimization.DistributedLocalVersions).foreach {
      t =>
        withSession(w, OptimizerOptions().withDisabled(t)) { s =>
          s.planned("from t select id, v") { (plan, run) =>
            plan.processBound.values.mkString shouldContain "ManagedTable"
            run() shouldBe duckdb(duckT, "select id, v from t")
          }
        }
    }
  }

  private class Delegate(c: LocalCluster) extends QueryCluster:
    def prepare(plan: RuntimePlan): ClusterPlan                      = c.prepare(plan)
    def run(plan: ClusterPlan, cancel: ClusterCancel): SpooledResult = c.run(plan, cancel)
    def options: ClusterOptions                                      = c.options
    def optimizer: OptimizerOptions                                  = c.optimizer
    def write(plan: ClusterPlan, write: ClusterWrite, cancel: ClusterCancel): Unit = c.write(
      plan,
      write,
      cancel
    )

  // A source as workers without its folder open it
  private class Unmounted(s: TableSource) extends TableSource:
    def name: String                                  = s.name
    def schema: Schema                                = s.schema
    def scan(spec: ScanSpec): Iterator[Batch]         = s.scan(spec)
    override def descriptor: Option[SourceDescriptor] = s
      .descriptor
      .map {
        case p: SourceDescriptor.Parquet =>
          def away(f: String) = s"/not-mounted${f}"
          p.copy(
            path = away(p.path),
            versions = p
              .versions
              .map(v => v.copy(v.files.map((f, x) => away(f) -> x), v.metadata.map(away)))
          )
        case other =>
          other
      }

  private def unmounted(p: RuntimePlan): RuntimePlan =
    p.withChildren(p.children.map(unmounted)) match
      case s: RuntimePlan.Scan =>
        s.copy(source = Unmounted(s.source))
      case other =>
        other

  private class OtherHosts(c: LocalCluster) extends Delegate(c):
    override def prepare(plan: RuntimePlan): ClusterPlan =
      val p = c.prepare(unmounted(plan))
      // A plan bound to this process would find the table
      p.processBound shouldBe Map.empty
      p

  private val Hidden =
    "the local engine: workers don't see the folder of a table that the query reads"

  test("should fail a query that it runs itself if the table has other columns by then") {
    val w = newWarehouse()
    class Altering(c: LocalCluster) extends OtherHosts(c):
      override def run(plan: ClusterPlan, cancel: ClusterCancel): SpooledResult =
        alter(w, TableAlteration.AddColumn(Field("added", PType.Int64)))
        super.run(plan, cancel)
    withSession(w, on = Altering(_)) { s =>
      intercept[WvletLangException](s.run("from t")).getMessage shouldContain
        "columns of a table changed"
    }
  }

  test("should run a query itself when no worker sees the folder that its planning reads") {
    withSession(newWarehouse(), on = OtherHosts(_)) { s =>
      s.run(
        "from t where id = (from t where id > 3 order by id limit 1 select id) select id"
      ) shouldBe Seq("4")
      (s.placed ++ s.moved) shouldBe Seq(Hidden)
    }
  }

  test("should run a query itself when no worker sees the folder") {
    Seq(
      "from t select id, v"                -> "select id, v from t",
      "from t group by v agg _.count as n" -> "select v, count(*) from t group by v",
      // `unmounted` doesn't reach the source of a CTE, but that of `t`
      """with a as { from t where id < 10 }
        |from a join a as b on a.id = b.id join t as c on a.id = c.id
        |select a.id, b.v""".stripMargin -> "select id, v from t where id < 10"
    ).foreach { (query, check) =>
      withSession(newWarehouse(), on = OtherHosts(_)) { s =>
        s.run(query) shouldBe duckdb(duckT, check)
        s.placed.head shouldContain "the cluster"
        s.moved shouldBe Seq(Hidden)
        // It tried another worker first
        s.cluster.coordinator.stats.queryRetries.get() shouldBe 1

        // The next query doesn't ask the workers again
        s.placed = Nil
        s.run(query) shouldBe duckdb(duckT, check)
        s.placed shouldBe Seq(Hidden)
        s.moved.size shouldBe 1
        s.cluster.coordinator.stats.queryRetries.get() shouldBe 1
      }
    }
  }

  test("should run a query itself when no worker sees the folder that a part of it reads") {
    class Parts(c: LocalCluster) extends OtherHosts(c):
      override def accepts(plan: ClusterPlan): Boolean = !plan.explain.contains("Join")
    withSession(newWarehouse(), on = Parts(_)) { s =>
      s.run("from t join t as u on t.id = u.v select t.id, u.id") shouldBe
        duckdb(duckT, "select t.id, u.id from t join t u on t.id = u.v")
      s.placed.head shouldContain "the cluster in part"
      s.moved.size shouldBe 1
    }
  }

  test("should stop the other parts of a query once a part's table is hidden from the workers") {
    val w = newWarehouse()
    w.replace("s", two, rowsOf(0, 100))
    val slowStarted = CountDownLatch(1)
    val slowStopped = CountDownLatch(1)
    val hiddenPlans = ConcurrentLinkedQueue[StagePlan]()
    class Parts(c: LocalCluster) extends Delegate(c):
      // The aggregations: the engine builds joins at once over a scan that it runs itself
      override def accepts(plan: ClusterPlan): Boolean =
        plan.stages.stages.size > 1 && !plan.explain.contains("Join")
      override def prepare(plan: RuntimePlan): ClusterPlan =
        // The workers see only `s`
        if HiddenTables.tablesOf(plan).forall(_.contains("/s/")) then
          c.prepare(plan)
        else
          val p = c.prepare(unmounted(plan))
          hiddenPlans.add(p.stages)
          p
      override def run(plan: ClusterPlan, cancel: ClusterCancel): SpooledResult =
        if hiddenPlans.asScala.exists(_ eq plan.stages) then
          slowStarted.await(20, TimeUnit.SECONDS)
        else
          slowStarted.countDown()
          cancel.onCancel(() => slowStopped.countDown())
          slowStopped.await(20, TimeUnit.SECONDS)
        c.run(plan, cancel)
    withSession(w, on = Parts(_)) { s =>
      s.run("""from t
          |join { from s group by v agg id.max as m } as a on t.id = a.m
          |join { from t group by v agg id.min as n } as b on t.v = b.n
          |select t.id, b.n""".stripMargin) shouldBe
        duckdb(
          duckT,
          "create table s as select * from t where id < 100",
          """select t.id, b.n from t
          |join (select v, max(id) as m from s group by v) a on t.id = a.m
          |join (select v, min(id) as n from t group by v) b on t.v = b.n""".stripMargin
        )
      slowStarted.getCount shouldBe 0
      slowStopped.getCount shouldBe 0
      s.placed.head shouldContain "the cluster in part"
      s.moved shouldBe Seq(Hidden)
    }
  }

  test("should ask the workers again for a hidden table as long after as for a failing worker") {
    var now    = 1000L
    val hidden = HiddenTables(() => now)
    hidden.add("/w/s/t/metadata/v1.metadata.json")
    now += ClusterCoordinator.StrikeKeptMillis - 1
    // The folder counts, not the version
    hidden.contains("/w/s/t/metadata/v2.metadata.json") shouldBe true
    hidden.contains("/w/s/u/metadata/v1.metadata.json") shouldBe false
    now += 1
    hidden.contains("/w/s/t/metadata/v2.metadata.json") shouldBe false
  }

  test("should move a query for a hidden table only before it returns rows") {
    def cancelled = ClusterCancel.cancelled()
    val hidden    = TableFolderMissing("hidden")

    // A finished part isn't stopped, a running one is, and one not started yet doesn't start
    val parts       = ClusterParts(_ => true)
    val (done, run) = (ClusterCancel(), ClusterCancel())
    parts.run(done)("rows") shouldBe "rows"
    intercept[TableFolderMissing] {
      parts.run(run) {
        intercept[TableFolderMissing](parts.run(ClusterCancel())(throw hidden))
        run.isCancelled shouldBe true
        throw cancelled
      }
    } shouldBeTheSameInstanceAs hidden
    done.isCancelled shouldBe false
    intercept[TableFolderMissing](parts.run(ClusterCancel())(fail("started")))
    parts.returnsRows() shouldBe false

    // Once a row was returned, the other parts go on
    val returning = ClusterParts(_ => true)
    returning.returnsRows() shouldBe true
    val other = ClusterCancel()
    returning.run(other) {
      intercept[TableFolderMissing](returning.run(ClusterCancel())(throw hidden))
      other.isCancelled shouldBe false
    }
    returning.movesFor(hidden) shouldBe false

    // A query that moves for one table does so whichever failure the engine raises
    val both = ClusterParts(_ eq hidden)
    both.movesFor(TableFolderMissing("gone")) shouldBe false
    both.movesFor(hidden) shouldBe true
    both.movesFor(TableFolderMissing("gone")) shouldBe true

    // A table that this process doesn't see either stops nothing, and a cancellation stays one
    val gone = ClusterParts(_ => false)
    gone.run(other) {
      intercept[TableFolderMissing](gone.run(ClusterCancel())(throw hidden))
      other.isCancelled shouldBe false
    }
    intercept[WvletLangException](gone.run(ClusterCancel())(throw cancelled)).statusCode shouldBe
      StatusCode.QUERY_CANCELLED
  }

  test("should remember the table that no worker sees when a raced query's local side wins") {
    val asked = AtomicInteger()
    val ended = CountDownLatch(1)
    class Counting(c: LocalCluster) extends OtherHosts(c):
      override def run(plan: ClusterPlan, cancel: ClusterCancel): SpooledResult =
        asked.incrementAndGet()
        try c.run(plan, cancel)
        finally ended.countDown()
    // The local side waits for the cluster side to fail
    class Racing(c: QueryCluster)
        extends ClusterAccelerator(c, ModeOptions().withMode(ExecutionMode.Race)):
      override def race(cpu: Operator, accelerated: Operator): Operator =
        val waiting =
          new Operator:
            def schema: Schema               = cpu.schema
            protected def nextBatch(): Batch =
              ended.await(20, TimeUnit.SECONDS)
              cpu.next()
            override def close(): Unit = cpu.close()
        super.race(waiting, accelerated)
    withSession(newWarehouse(), on = Counting(_), by = Racing(_)) { s =>
      val tasks = AtomicInteger()
      s.cluster.setOnTaskStart((_, _, _, _) => tasks.incrementAndGet())
      val rows = duckdb(duckT, "select id, v from t")
      s.run("from t select id, v") shouldBe rows
      s.placed.head shouldContain "at once"
      (tasks.get() > 0) shouldBe true
      asked.get() shouldBe 1

      // The next query doesn't ask the workers again
      s.placed = Nil
      tasks.set(0)
      s.run("from t select id, v") shouldBe rows
      s.placed shouldBe Seq(Hidden)
      tasks.get() shouldBe 0
      asked.get() shouldBe 1
      // The race gave the first query's rows, so it didn't start over
      s.moved shouldBe Nil
    }
  }

  test("should write the rows of a query itself when no worker sees the folder it reads") {
    val w = newWarehouse()
    withSession(w, on = OtherHosts(_)) { s =>
      s.save("from t where id < 10", "u")
      w.table("u").scan(ScanSpec()).map(_.size).sum shouldBe 10
      s.cluster.coordinator.stats.queryRetries.get() shouldBe 1
      s.placed.last shouldBe Hidden
    }
  }

  test("should fail a query whose table is gone for every process") {
    val w = newWarehouse()
    class Dropping(c: LocalCluster) extends Delegate(c):
      override def run(plan: ClusterPlan, cancel: ClusterCancel): SpooledResult =
        w.drop("t")
        c.run(plan, cancel)
    withSession(w, on = Dropping(_)) { s =>
      intercept[WvletLangException](s.run("from t select id, v")).getMessage shouldContain
        "changed while the query was reading it"
    }
  }

  test("should tell a missing table folder from other failures") {
    TaskFailure.of(RuntimeException(TableFolderMissing("x"))) shouldBe TaskFailure.NoTableFolder
  }

end ClusterWarehouseTablesTest
