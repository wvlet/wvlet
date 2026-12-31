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
package wvlet.lang.oltp.mirror.bench

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.MemTable
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Field
import wvlet.lang.engine.vector.LongVec
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.Schema
import wvlet.lang.model.plan.ExecuteQuery
import wvlet.lang.model.plan.ExecuteTasks
import wvlet.lang.model.plan.ExecutionPlan
import wvlet.lang.model.plan.Relation
import wvlet.lang.oltp.Bytes
import wvlet.lang.oltp.OltpConfig
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.mirror.MirrorConfig
import wvlet.lang.oltp.mirror.MirrorSubscriber
import wvlet.lang.oltp.mirror.MirrorTable
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.log.LogSupport

import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.atomic.AtomicBoolean
import scala.collection.mutable.ArrayBuffer

/**
  * Analytic queries over a mirrored table (O2 of the OLTP plan): loads `records` rows of
  * `usertable(k, g, v)` into an OLTP store, mirrors them into an L-Store database on local disk,
  * updates random rows with `clients` threads for `update-seconds` while cutting every
  * `cut-millis`, then cuts once more at version V. Each query then runs `reps` times, after one
  * untimed run, through [[WvletEngine]] two ways at the same version V: over the mirrored L-Store
  * table, and over the OLTP snapshot at V (a scan of `beginAt(V)` into an in-memory table, timed as
  * part of the query). It fails when the two disagree.
  *
  * `./sbt "oltpJVM/Test/runMain wvlet.lang.oltp.mirror.bench.MirrorAnalyticsBench --records=1000000"`
  */
object MirrorAnalyticsBench extends LogSupport:
  case class Options(
      records: Int = 1000000,
      groups: Int = 100,
      clients: Int = 16,
      updateSeconds: Int = 10,
      cutMillis: Int = 1000,
      reps: Int = 5,
      dir: Option[String] = None
  )

  def parse(args: Seq[String]): Options =
    args.foldLeft(Options()) { (o, arg) =>
      arg.stripPrefix("--").split("=", 2) match
        case Array("records", v) =>
          o.copy(records = v.toInt)
        case Array("groups", v) =>
          o.copy(groups = v.toInt)
        case Array("clients", v) =>
          o.copy(clients = v.toInt)
        case Array("update-seconds", v) =>
          o.copy(updateSeconds = v.toInt)
        case Array("cut-millis", v) =>
          o.copy(cutMillis = v.toInt)
        case Array("reps", v) =>
          o.copy(reps = v.toInt)
        case Array("dir", v) =>
          o.copy(dir = Some(v))
        case _ =>
          throw IllegalArgumentException(s"Unknown option: ${arg}")
    }

  private val schema = Schema(
    IndexedSeq(Field("k", PType.Int64), Field("g", PType.Int64), Field("v", PType.Int64))
  )

  private val prefix = Bytes("user/")

  val table: MirrorTable = MirrorTable(
    "usertable",
    prefix,
    schema,
    "k",
    pk => Bytes.readLong(pk, 0),
    (pk, v) => IndexedSeq(Bytes.readLong(pk, 0), Bytes.readLong(v, 0), Bytes.readLong(v, 8))
  )

  /** The queries, by name */
  val queries: Seq[(String, String)] = Seq(
    "count-sum" -> "from usertable select count(*) as n, sum(v) as total",
    "group-by"  ->
      "from usertable group by g select g, count(*) as n, sum(v) as total, max(v) as mx order by g",
    "filter-agg" -> "from usertable where v % 7 = 0 group by g select g, count(*) as n order by g",
    "top-k"      -> "from usertable order by v desc, k select k, v limit 10"
  )

  /** The median times of one query, in milliseconds */
  case class QueryResult(
      name: String,
      rows: Int,
      lstoreMillis: Double,
      oltpMillis: Double,
      oltpScanMillis: Double
  )

  case class Result(
      options: Options,
      version: Long,
      lstoreCommits: Long,
      mirrorFiles: Int,
      queries: Seq[QueryResult]
  ):
    def report: String =
      val o = options
      (
        Seq(
          s"records=${o.records} groups=${o.groups} clients=${o.clients} " +
            s"update-seconds=${o.updateSeconds} cut-millis=${o.cutMillis} reps=${o.reps}",
          s"version=${version} lstore-commits=${lstoreCommits} mirror-files=${mirrorFiles}"
        ) ++
          queries.map(q =>
            f"  ${q.name}: rows=${q.rows} lstore=${q.lstoreMillis}%.1fms " +
              f"oltp-snapshot=${q.oltpMillis}%.1fms (scan ${q.oltpScanMillis}%.1fms) equal=true"
          )
      ).mkString("\n")

  private def row(g: Long, v: Long): Bytes = Bytes.ofLong(g) ++ Bytes.ofLong(v)

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def relationOf(e: ExecutionPlan): Option[Relation] =
    e match
      case ExecuteQuery(q: Relation) =>
        Some(q)
      case ExecuteTasks(ts) =>
        ts.iterator.flatMap(relationOf).nextOption()
      case _ =>
        None

  /** Runs `query` on `engine`; returns its rows as strings, in order */
  private def runQuery(engine: WvletEngine, query: String): Seq[String] =
    val unit      = CompilationUnit.fromWvletString(query)
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val q         = relationOf(unit.executionPlan).getOrElse(
      throw IllegalArgumentException(s"No query in ${query}")
    )
    engine.execute(q).rows.map(_.mkString(",")).toSeq

  /** The rows of `usertable` the store holds at `version`, as an in-memory table */
  private def snapshot(store: OltpStore, version: Long): MemTable =
    val tx = store.beginAt(version)
    try
      val kvs = tx.scanPrefix(prefix)
      val n   = kvs.size
      val k   = new Array[Long](n)
      val g   = new Array[Long](n)
      val v   = new Array[Long](n)
      var i   = 0
      while i < n do
        val (key, value) = kvs(i)
        k(i) = Bytes.readLong(key, prefix.length)
        g(i) = Bytes.readLong(value, 0)
        v(i) = Bytes.readLong(value, 8)
        i += 1
      val batch = Batch(
        Array(
          LongVec(PType.Int64, k, null),
          LongVec(PType.Int64, g, null),
          LongVec(PType.Int64, v, null)
        ),
        n
      )
      MemTable("usertable", schema, Seq(batch))
    finally
      tx.rollback()

  private def median(xs: Seq[Double]): Double =
    val s = xs.sorted
    s(s.size / 2)

  private def millisSince(t0: Long): Double = (System.nanoTime() - t0) / 1e6

  def run(o: Options): Result =
    val root = o
      .dir
      .getOrElse {
        val base = IOPath.of("target", "oltp-mirror-analytics")
        FileSystem.createDirectoryIfNotExists(base)
        FileSystem.createTempDirectory("lstore", Some(base)).toString
      }
    val store = OltpStore.inMemory(OltpConfig())
    val w     = new LogWarehouse(root, LogWarehouse.openOrCreate(root))
    val sub   = MirrorSubscriber(store, w, MirrorConfig("bench", Seq(table)))
    try
      (0 until o.records)
        .grouped(1000)
        .foreach { ks =>
          val tx = store.begin()
          ks.foreach(k => tx.put(prefix ++ Bytes.ofLong(k), row(k % o.groups, 0)))
          tx.commit()
        }
      sub.cut()
      val loadedHead = w.catalog.head

      val running = AtomicBoolean(true)
      val writers = (0 until o.clients).map { _ =>
        val t = Thread(() =>
          val rnd = ThreadLocalRandom.current()
          while running.get() do
            val k  = rnd.nextLong(o.records)
            val tx = store.begin()
            tx.put(prefix ++ Bytes.ofLong(k), row(k % o.groups, rnd.nextLong(1000000)))
            try
              tx.commit()
            catch
              case e: WvletLangException if e.statusCode == StatusCode.COMMIT_CONFLICT =>
                ()
        )
        t.setDaemon(true)
        t.start()
        t
      }
      val end = System.nanoTime() + o.updateSeconds * 1000000000L
      while System.nanoTime() < end do
        Thread.sleep(o.cutMillis)
        sub.cut()
      running.set(false)
      writers.foreach(_.join())
      sub.cut()
      // So that none runs beside the timed queries
      sub.awaitCompaction()
      val version = sub.version.getOrElse(0L)
      w.refresh()
      val mirrored = w.table("usertable")

      val lstore = WvletEngine()
      lstore.catalog.register(mirrored)
      val results = queries.map { (name, query) =>
        val lstoreTimes = ArrayBuffer.empty[Double]
        val oltpTimes   = ArrayBuffer.empty[Double]
        val scanTimes   = ArrayBuffer.empty[Double]
        var rows        = 0
        // The first run warms up the JIT and isn't timed
        (0 to o.reps).foreach { rep =>
          val t0     = System.nanoTime()
          val fromLs = runQuery(lstore, query)
          val t1     = System.nanoTime()
          val snap   = snapshot(store, version)
          val t2     = System.nanoTime()
          val engine = WvletEngine()
          engine.catalog.register(snap)
          val fromOltp = runQuery(engine, query)
          if rep > 0 then
            lstoreTimes += (t1 - t0) / 1e6
            scanTimes += (t2 - t1) / 1e6
            oltpTimes += millisSince(t1)
          if fromLs != fromOltp then
            throw IllegalStateException(
              s"${name} differs at version ${version}:\n  lstore: ${fromLs.take(10)}\n" +
                s"  oltp:   ${fromOltp.take(10)}"
            )
          rows = fromLs.size
        }
        QueryResult(
          name,
          rows,
          median(lstoreTimes.toSeq),
          median(oltpTimes.toSeq),
          median(scanTimes.toSeq)
        )
      }
      Result(o, version, w.catalog.head - loadedHead, mirroredFiles(w), results)
    finally
      sub.close()
      store.close()
    end try

  end run

  private def mirroredFiles(w: LogWarehouse): Int = w.parts("usertable", schema)._1.size

  def main(args: Array[String]): Unit = println(run(parse(args.toSeq)).report)

end MirrorAnalyticsBench
