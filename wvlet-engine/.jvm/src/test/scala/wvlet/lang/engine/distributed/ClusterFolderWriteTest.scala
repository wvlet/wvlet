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
import wvlet.lang.api.v1.query.ClusterTaskStatus
import wvlet.lang.compiler.*
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.TableWriter
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.lstore.LogProtocol
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters.*

/** `save to` and `append to` a folder of Parquet files, written by the tasks of a cluster */
class ClusterFolderWriteTest extends UniTest:
  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
  private val dir      = Files.createTempDirectory("wvlet-cluster-write").toRealPath()
  private val Rows     = 12_000
  private val parquet  = Map[String, Any]("format" -> "parquet")

  // Several files and row groups, so that every query has several leaf tasks
  private val source =
    val d = Files.createDirectory(dir.resolve("source"))
    val c = DriverManager.getConnection("jdbc:duckdb:")
    try (0 until 4).foreach { i =>
        c.createStatement()
          .execute(s"""copy (select i::bigint as id, (i % 7)::bigint as k, 'n' || i as name
               |from range(${i * Rows / 4}, ${(i + 1) * Rows / 4}) t(i))
               |to '${d}/part-${i}.parquet' (format parquet, row_group_size 2048)""".stripMargin)
      }
    finally c.close()
    d

  // The rows leave the leaf stage
  private val copy = s"from '${source}' select id, k, name"
  // The rows leave a stage that reads an exchange
  private val grouped = s"from '${source}' group by id select id, k.sum as k"

  private val options = ClusterOptions()
    .withWorkers(3)
    .withSlots(1)
    .withTasks(3)
    .withBuckets(4)
    .withPageRows(100)
    .withChunkRows(500)
    .withHeartbeatMillis(20)
    .withLeaseMillis(300)

  // Re-planning would merge the few rows of these queries into one task
  private val keepBuckets = OptimizerOptions().withDisabled(Optimization.DistributedAdaptiveBuckets)

  private def withCluster[A](
      f: (LocalCluster, WvletEngine) => A,
      optimizer: OptimizerOptions = OptimizerOptions()
  ): A =
    val cluster = LocalCluster(WvletEngine(optimizer = optimizer), options)
    try f(
        cluster,
        WvletEngine(optimizer = optimizer, accelerator = Some(ClusterAccelerator(cluster)))
      )
    finally cluster.close()

  private def relation(query: String): (wvlet.lang.model.plan.Relation, Context) =
    val unit = CompilationUnit.fromWvletString(query)
    val r    = compiler.compileSingleUnit(unit)
    if r.hasFailures then
      fail(r.failureReport.values.mkString("\n"))
    (EngineTPCHBench.queryOf(unit).get, r.context)

  private def save(e: WvletEngine, query: String, to: Path): Unit =
    val (q, ctx) = relation(query)
    TableWriter(e, _ => None).saveToFile(s"${to}/", q, parquet, e)(using ctx)

  private def append(e: WvletEngine, query: String, to: Path): Unit =
    val (q, ctx) = relation(query)
    TableWriter(e, _ => None).appendToFile(s"${to}/", q, e)(using ctx)

  private def rows(folder: Path): Seq[Seq[Any]] = ParquetSource("t", folder.toString)
    .scan(ScanSpec())
    .flatMap(b => Iterator.range(0, b.size).map(b.row(_).toSeq))
    .toSeq
    .sortBy(_.head.asInstanceOf[Number].longValue)

  private def ids(folder: Path): Seq[Long] = rows(folder).map(_.head.asInstanceOf[Number].longValue)

  private def filesUnder(p: Path): Seq[Path] =
    val s = Files.walk(p)
    try s.iterator().asScala.filter(Files.isRegularFile(_)).toVector.sorted
    finally s.close()

  // Hidden folders of writes, which every write removes when it ends
  private def leftovers: Seq[String] =
    val s = Files.list(dir)
    try s.iterator().asScala.map(_.getFileName.toString).filter(_.startsWith(".")).toVector
    finally s.close()

  private def failure(run: => Any): WvletLangException =
    try
      run
      fail("The write should fail")
    catch
      case e: WvletLangException =>
        e

  private lazy val expectedCopy =
    val to = dir.resolve("expected-copy")
    save(WvletEngine(), copy, to)
    rows(to)

  test("should write the local engine's rows from several tasks") {
    expectedCopy.size shouldBe Rows
    withCluster { (cluster, e) =>
      val to = dir.resolve("copy")
      save(e, copy, to)
      rows(to) shouldBe expectedCopy
      filesUnder(to).size > 1 shouldBe true
      // No row went through the coordinator
      cluster.stats.resultRows.get() shouldBe 0L
    }
    withCluster(
      { (_, e) =>
        val local = dir.resolve("grouped-local")
        save(WvletEngine(), grouped, local)
        val agg = dir.resolve("grouped")
        save(e, grouped, agg)
        rows(agg) shouldBe rows(local)
        filesUnder(agg).size > 1 shouldBe true
        ParquetSource("t", agg.toString).schema shouldBe ParquetSource("t", local.toString).schema
      },
      keepBuckets
    )
    leftovers shouldBe Nil
  }

  test("should write on the cluster alone when the query would race") {
    val cluster = LocalCluster(WvletEngine(), options)
    try
      val race = ModeOptions().withMode(ExecutionMode.Race)
      val e    = WvletEngine(accelerator = Some(ClusterAccelerator(cluster, race)))
      val to   = dir.resolve("race")
      save(e, copy, to)
      rows(to) shouldBe expectedCopy
      // Tasks write several files, the coordinator one
      filesUnder(to).size > 1 shouldBe true
    finally
      cluster.close()
    leftovers shouldBe Nil
  }

  test("should keep the order of a sorted query and the columns of an empty one") {
    withCluster { (_, e) =>
      val sorted = dir.resolve("sorted")
      save(e, s"${copy}\norder by id desc", sorted)
      ParquetSource("t", sorted.toString)
        .scan(ScanSpec())
        .flatMap(b => Iterator.range(0, b.size).map(b.row(_)(0).asInstanceOf[Number].longValue))
        .toSeq shouldBe (Rows - 1L to 0L by -1L)
      val empty = dir.resolve("empty")
      save(e, s"${copy}\nwhere id < 0", empty)
      filesUnder(empty).size shouldBe 1
      rows(empty) shouldBe Nil
      ParquetSource("t", empty.toString).schema.names shouldBe IndexedSeq("id", "k", "name")
    }
  }

  test("should append to a folder in one commit, cast to its columns") {
    withCluster { (_, e) =>
      val to = dir.resolve("append")
      append(e, s"from '${source}' where id < 100 select id, k, name", to)
      val before = ParquetSource("t", to.toString).schema
      append(e, s"from '${source}' where id >= 100 select id::int as x, k, name", to)
      ParquetSource("t", to.toString).schema shouldBe before
      rows(to) shouldBe expectedCopy
      // Nothing to add
      val files = filesUnder(to)
      append(e, s"${copy}\nwhere id < 0", to)
      filesUnder(to) shouldBe files
      failure(append(e, s"from '${source}' select id", to)).getMessage shouldContain "3 columns"
      filesUnder(to) shouldBe files
    }
    leftovers shouldBe Nil
  }

  test("should refuse a folder that has files, or partitions") {
    withCluster { (_, e) =>
      val e1 = failure(save(e, copy, source))
      e1.statusCode shouldBe StatusCode.COMMIT_CONFLICT
      filesUnder(source).size shouldBe 4
      val parts = dir.resolve("parts/dt=1")
      Files.createDirectories(parts)
      Files.copy(source.resolve("part-0.parquet"), parts.resolve("p.parquet"))
      failure(append(e, copy, parts.getParent)).getMessage shouldContain "partitioned"
      val text = Files.createDirectory(dir.resolve("text"))
      Files.writeString(text.resolve("a.txt"), "a")
      failure(append(e, copy, text)).getMessage shouldContain "no Parquet files"
      // Their Parquet files alone don't make a folder of files
      for (marker, kind) <- Seq(
          "_delta_log/00000000000000000000.json" -> "Delta table",
          LogProtocol.path(1)                    -> "L-Store database"
        )
      do
        val table = Files.createDirectory(dir.resolve(kind.replace(' ', '-')))
        Files.copy(source.resolve("part-0.parquet"), table.resolve("part-0.parquet"))
        Files.createDirectories(table.resolve(marker).getParent)
        Files.writeString(table.resolve(marker), "{}")
        val files = filesUnder(table)
        failure(append(e, copy, table)).getMessage shouldContain kind
        filesUnder(table) shouldBe files
      // An empty folder is as good as none
      val empty = Files.createDirectory(dir.resolve("made"))
      save(e, copy, empty)
      ids(empty).size shouldBe Rows
    }
    leftovers shouldBe Nil
  }

  test("should write to the folder that a link leads to") {
    withCluster { (_, e) =>
      val real = Files.createDirectories(dir.resolve("real/t"))
      val link = Files.createSymbolicLink(dir.resolve("link"), Path.of("real/t"))
      save(e, s"${copy}\nwhere id < 100", link)
      append(e, s"${copy}\nwhere id >= 100", link)
      Files.isSymbolicLink(link) shouldBe true
      ids(real) shouldBe (0L until Rows.toLong)
      Files.list(dir.resolve("real")).count() shouldBe 1L

      val dots = dir.resolve("dots")
      Files.createDirectory(dots)
      val (q, ctx) = relation(copy)
      TableWriter(e, _ => None).saveToFile(s"${dots}/./", q, parquet, e)(using ctx)
      ids(dots).size shouldBe Rows
      Files.list(dots).noneMatch(_.getFileName.toString.startsWith(".")) shouldBe true
    }
    leftovers shouldBe Nil
  }

  test("should refuse a folder that files can't be moved into, before the query runs") {
    withCluster { (cluster, e) =>
      val to = Files.createDirectory(dir.resolve("read-only"))
      to.toFile.setWritable(false)
      try
        failure(save(e, copy, to)).statusCode shouldBe StatusCode.INVALID_ARGUMENT
        cluster.stats.queries.get() shouldBe 0L
      finally
        to.toFile.setWritable(true)
    }
    leftovers shouldBe Nil
  }

  test("should write each row once when a worker dies while its tasks write") {
    Seq("copy" -> copy, "grouped" -> grouped).foreach { (name, query) =>
      withCluster(
        { (cluster, e) =>
          val killed = AtomicBoolean(false)
          cluster.setOnAttemptStart { (a, worker) =>
            // The root stage is 0 for the copy, and reads an exchange for the aggregation
            if (name == "copy" || a.stage > 0) && killed.compareAndSet(false, true) then
              cluster.killWorker(worker)
          }
          val to = dir.resolve(s"killed-${name}")
          save(e, query, to)
          killed.get() shouldBe true
          ids(to) shouldBe (0L until Rows.toLong)
        },
        keepBuckets
      )
    }
    leftovers shouldBe Nil
  }

  test("should not write a committed task again when its worker is lost") {
    withCluster { (cluster, e) =>
      val starts = AtomicInteger()
      val killed = AtomicBoolean(false)
      cluster.setOnAttemptStart { (a, worker) =>
        starts.incrementAndGet()
        // One slot per worker and three tasks: hold the others until task 0 has committed
        if a.task != 0 && !killed.get() then
          val until = System.currentTimeMillis() + 10_000
          while firstCommitted(cluster).isEmpty && System.currentTimeMillis() < until do
            Thread.sleep(5)
          firstCommitted(cluster)
            .filter(w => w != worker && killed.compareAndSet(false, true))
            .foreach { w =>
              cluster.killWorker(w)
              // Past the lease, so that the coordinator counts it as lost
              val lost = System.currentTimeMillis() + 10_000
              while cluster.stats.lostWorkers.get() == 0 && System.currentTimeMillis() < lost do
                Thread.sleep(5)
            }
      }
      val to = dir.resolve("committed")
      save(e, copy, to)
      killed.get() shouldBe true
      cluster.stats.lostWorkers.get() shouldBe 1L
      cluster.stats.queryRetries.get() shouldBe 0L
      cluster.stats.taskRetries.get() shouldBe 0L
      ids(to) shouldBe (0L until Rows.toLong)
    }
  }

  // The worker whose attempt of a task 0 finished
  private def firstCommitted(cluster: LocalCluster): Option[Int] = cluster
    .taskSpans(0L, Long.MaxValue)
    .find(s => s.task == 0 && s.status == ClusterTaskStatus.FINISHED)
    .map(_.worker.stripPrefix("w").toInt)

  test("should leave the target unchanged when the query fails or is cancelled") {
    withCluster { (cluster, e) =>
      val to = dir.resolve("failed")
      failure(save(e, s"from '${source}' select id, (name::bigint) as n", to))
      Files.exists(to) shouldBe false

      // Cancelled while every attempt is still about to start
      val caller    = Thread.currentThread()
      val once      = AtomicBoolean(false)
      val cancelled = CountDownLatch(1)
      cluster.setOnAttemptStart { (_, _) =>
        if once.compareAndSet(false, true) then
          caller.interrupt()
        cancelled.await(10, TimeUnit.SECONDS)
      }
      val stopped =
        try
          save(e, copy, to)
          false
        catch
          case _: Exception =>
            true
        finally
          cancelled.countDown()
          Thread.interrupted()
      stopped shouldBe true
      Files.exists(to) shouldBe false
    }
    leftovers shouldBe Nil
  }

  test("should fail when another writer fills the folder while the query runs") {
    withCluster { (cluster, e) =>
      val to   = dir.resolve("conflict")
      val once = AtomicBoolean(false)
      cluster.setOnAttemptStart { (_, _) =>
        if once.compareAndSet(false, true) then
          Files.createDirectory(to)
          Files.copy(source.resolve("part-0.parquet"), to.resolve("other.parquet"))
      }
      failure(save(e, copy, to)).statusCode shouldBe StatusCode.COMMIT_CONFLICT
      filesUnder(to).map(_.getFileName.toString) shouldBe Seq("other.parquet")
    }
    leftovers shouldBe Nil
  }

  test("should publish only the files that the commit names") {
    val to     = dir.resolve("late")
    val target = FolderTarget(s"${to}/", "W", append = false, _ => ())
    target.prepare()
    val commit = WriteCommit("W", target, tasks = 1)
    val sink   = WriteSink.of(target.attempts, Schema(IndexedSeq(Field("id", PType.Int64))), None)
    def write(attempt: Int, id: Long): Seq[WrittenFile] =
      val out = VecBuilder(PType.Int64, 1)
      out.add(id)
      sink.write(
        WriteFiles.prefix("W", 0, attempt),
        sink.schema,
        Iterator(Batch(Array(out.result()), 1))
      )
    val first  = commit.start(0).get
    val second = commit.start(0).get
    val late   = write(second, 2L)
    commit.complete(0, first, write(first, 1L)) shouldBe true
    commit.complete(0, second, late) shouldBe false
    commit.commit()
    ids(to) shouldBe Seq(1L)
    target.landed() shouldBe true
    commit.cleanup()
    Files.exists(Path.of(late.head.path)) shouldBe false
    target.close()
    // An attempt that starts to write after the cleanup makes no folder
    intercept[WriteFolderMissing](write(3, 3L))
    leftovers shouldBe Nil
  }

  test("should have the coordinator write when a worker doesn't see the folder") {
    withCluster { (cluster, _) =>
      val e = WvletEngine(accelerator =
        Some(ClusterAccelerator(OtherHosts(cluster)(s => s.copy(dir = s"${s.dir}-elsewhere"))))
      )
      val to      = dir.resolve("unshared")
      var placed  = Seq.empty[String]
      val monitor =
        new QueryProgressMonitor:
          override def engineQueryPlaced(placement: String): Unit = placed :+= placement
          override def reportProgress(metric: wvlet.lang.compiler.query.QueryMetric): Unit = ()
      val (q, ctx) = relation(copy)
      TableWriter(e, _ => None).saveToFile(s"${to}/", q, parquet, e)(using
        ctx.withQueryProgressMonitor(monitor)
      )
      rows(to) shouldBe expectedCopy
      filesUnder(to).size shouldBe 1
      placed.last shouldContain "doesn't see the target's folder"
      // The query wasn't blamed on the worker
      cluster.stats.queryRetries.get() shouldBe 0L
    }
    leftovers shouldBe Nil
  }

  test("should have the coordinator write without distributed_writes") {
    withCluster(
      { (cluster, e) =>
        val to = dir.resolve("off")
        save(e, copy, to)
        rows(to) shouldBe expectedCopy
        filesUnder(to).size shouldBe 1
        cluster.stats.resultRows.get() shouldBe Rows.toLong
      },
      OptimizerOptions().withDisabled(Optimization.DistributedWrites)
    )
  }

end ClusterFolderWriteTest
