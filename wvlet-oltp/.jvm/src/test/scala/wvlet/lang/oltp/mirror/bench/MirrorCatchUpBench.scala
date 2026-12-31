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

import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.lang.oltp.Bytes
import wvlet.lang.oltp.LogArchive
import wvlet.lang.oltp.LogNode
import wvlet.lang.oltp.LsmStore
import wvlet.lang.oltp.OltpConfig
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.ReplicatedCommitLog
import wvlet.lang.oltp.mirror.MirrorConfig
import wvlet.lang.oltp.mirror.MirrorSubscriber
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.log.LogSupport

import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.atomic.AtomicLong

/**
  * Catch-up of a lagging mirror (plans/2026-12-13-oltp-mirror-mor-archive.md): a `records`-row
  * table in an OLTP store over a log replicated on three local nodes, with the archive in an
  * in-memory object store. The mirror is cut once, its pin is dropped, and `behind` single-row
  * updates follow, archived every `segment` versions. Then one subscriber catches up from the
  * archive in cuts of `step` versions, and another reloads a snapshot.
  *
  * `./sbt "oltpJVM/Test/runMain wvlet.lang.oltp.mirror.bench.MirrorCatchUpBench --behind=1000000"`
  */
object MirrorCatchUpBench extends LogSupport:
  case class Options(
      records: Int = 100000,
      behind: Long = 1000000L,
      segment: Long = 1000000L,
      step: Long = 1000000L,
      clients: Int = 256,
      dir: Option[String] = None
  )

  def parse(args: Seq[String]): Options =
    args.foldLeft(Options()) { (o, arg) =>
      arg.stripPrefix("--").split("=", 2) match
        case Array("records", v) =>
          o.copy(records = v.toInt)
        case Array("behind", v) =>
          o.copy(behind = v.toLong)
        case Array("segment", v) =>
          o.copy(segment = v.toLong)
        case Array("step", v) =>
          o.copy(step = v.toLong)
        case Array("clients", v) =>
          o.copy(clients = v.toInt)
        case Array("dir", v) =>
          o.copy(dir = Some(v))
        case _ =>
          throw IllegalArgumentException(s"Unknown option: ${arg}")
    }

  private def millisSince(start: Long): Long = (System.nanoTime() - start) / 1000000

  private def usedHeapMB: Long =
    val r = Runtime.getRuntime
    (r.totalMemory() - r.freeMemory()) / (1024 * 1024)

  def run(o: Options): String =
    val base = IOPath.of(o.dir.getOrElse("target/oltp-catch-up-bench"))
    FileSystem.createDirectoryIfNotExists(base)
    val root    = FileSystem.createTempDirectory("run", Some(base))
    val objects = MemoryObjectStore()
    val nodes   = (0 until 3).map(i => LogNode(i, root / s"node-${i}"))
    val log     = ReplicatedCommitLog.open(
      nodes,
      LogArchive(objects, ObjectUri("bench", "oltp")),
      "bench"
    )
    val store                                 = OltpStore(OltpConfig(), log, LsmStore.inMemory())
    val table                                 = MirrorBench.table
    def warehouse(name: String): LogWarehouse =
      val dir = (root / name).toString
      new LogWarehouse(dir, LogWarehouse.openOrCreate(dir))
    val config  = MirrorConfig("bench", Seq(table)).withMaxCatchUpVersions(o.step)
    val archive = warehouse("archive")
    val reload  = warehouse("reload")
    val lagging = MirrorSubscriber(store, archive, config)
    val fresh   = MirrorSubscriber(store, reload, config)
    try
      (0 until o.records)
        .grouped(1000)
        .foreach { ks =>
          val tx = store.begin()
          ks.foreach(k => tx.put(table.prefix ++ Bytes.ofLong(k), Bytes.ofLong(0)))
          tx.commit()
        }
      val from = lagging.cut().get
      fresh.cut()
      store.dropPin(lagging.pinName)

      // Updates until the store is `behind` versions past the mirror
      val target   = from + o.behind
      val loadFrom = System.nanoTime()
      val next     = AtomicLong(0)
      val writers  = (0 until o.clients).map { _ =>
        val t = Thread(() =>
          val rnd = ThreadLocalRandom.current()
          while next.getAndIncrement() < o.behind do
            val tx = store.begin()
            tx.put(
              table.prefix ++ Bytes.ofLong(rnd.nextLong(o.records)),
              Bytes.ofLong(rnd.nextLong())
            )
            tx.commit()
        )
        t.start()
        t
      }
      var archived = 0L
      while writers.exists(_.isAlive) || archived < target - o.segment do
        val v = store.currentVersion
        if v - archived >= o.segment then
          log.truncateBefore(archived + o.segment + 1)
          archived = log.writer.archived
        else
          Thread.sleep(10)
      writers.foreach(_.join())
      val loadMillis = millisSince(loadFrom)
      val to         = store.currentVersion
      System.gc()
      val heapBefore = usedHeapMB

      val peak    = AtomicLong(heapBefore)
      val sampler = Thread(() =>
        try
          while true do
            peak.accumulateAndGet(usedHeapMB, _ max _)
            Thread.sleep(20)
        catch
          case _: InterruptedException =>
            ()
      )
      sampler.start()
      val catchUpFrom = System.nanoTime()
      lagging.cutAt(to)
      val catchUpMillis = millisSince(catchUpFrom)
      sampler.interrupt()
      sampler.join()
      // So that none runs beside the timed reload
      lagging.awaitCompaction()

      val reloadFrom = System.nanoTime()
      fresh.reseed(to)
      val reloadMillis = millisSince(reloadFrom)

      Seq(
        s"records=${o.records} behind=${to - from} segment=${o.segment} step=${o.step}",
        s"archived=${log.writer.archived} segments=${objects.keys.count(_.contains("segments/"))}",
        f"load: ${loadMillis}ms (${o.behind * 1000.0 / loadMillis.max(1)}%.0f commits/s)",
        s"catch-up from the archive: ${catchUpMillis}ms (steps=${(to - from + o.step - 1) /
            o.step}, heap ${heapBefore}MB, peak ${peak.get()}MB)",
        s"snapshot reload: ${reloadMillis}ms",
        s"mirror version: archive=${lagging.version} reload=${fresh.version}"
      ).mkString("\n")
    finally
      lagging.close()
      fresh.close()
      store.close()
      nodes.foreach(_.close())
    end try

  end run

  def main(args: Array[String]): Unit = println(run(parse(args.toSeq)))

end MirrorCatchUpBench
