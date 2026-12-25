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
package wvlet.lang.oltp.bench

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.lang.oltp.*
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.io.IOPath

import java.util.concurrent.CountDownLatch
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

/**
  * Measures client replicas ([[ReplicaClient]]) against a store on local disk that publishes its
  * checkpoints to an in-memory object store, with `getMillis` added to every object-store read to
  * stand in for S3's first-byte latency:
  *
  *   - cold and warm point reads: the first read of a key on a new replica fetches the run's index
  *     and a block; the same read again hits the block cache. Reports the bytes fetched against the
  *     checkpoint's size.
  *   - replica lag: how long a replica takes to reach the store's current version while clients
  *     commit.
  *   - read-your-writes: the latency of a commit sent through a replica (it returns once the
  *     replica applied it), next to the same commit on the store directly.
  *
  * Options (`--name=value`): records, valueBytes, reads, clients, seconds, getMillis,
  * memtableBytes, dir.
  */
object ReplicaBench:
  case class Options(
      records: Int = 1000000,
      valueBytes: Int = 100,
      reads: Int = 1000,
      clients: Int = 8,
      seconds: Int = 10,
      getMillis: Long = 0,
      memtableBytes: Long = 16L << 20,
      dir: Option[String] = None
  )

  def parse(args: Seq[String]): Options =
    args.foldLeft(Options()) { (o, a) =>
      a.stripPrefix("--").split("=", 2) match
        case Array("records", v) =>
          o.copy(records = v.toInt)
        case Array("valueBytes", v) =>
          o.copy(valueBytes = v.toInt)
        case Array("reads", v) =>
          o.copy(reads = v.toInt)
        case Array("clients", v) =>
          o.copy(clients = v.toInt)
        case Array("seconds", v) =>
          o.copy(seconds = v.toInt)
        case Array("getMillis", v) =>
          o.copy(getMillis = v.toLong)
        case Array("memtableBytes", v) =>
          o.copy(memtableBytes = v.toLong)
        case Array("dir", v) =>
          o.copy(dir = Some(v))
        case _ =>
          throw IllegalArgumentException(s"Unknown option ${a}")
    }

  case class Stat(kind: String, count: Int, p50Micros: Long, p99Micros: Long):
    override def toString: String = s"  ${kind}: n=${count} p50=${p50Micros}us p99=${p99Micros}us"

  case class Result(o: Options, stats: Seq[Stat], numbers: Seq[(String, String)]):
    def report: String =
      val head =
        s"replica-bench records=${o.records} valueBytes=${o.valueBytes} clients=${o.clients} " +
          s"seconds=${o.seconds} getMillis=${o.getMillis}"
      ((head +: stats.map(_.toString)) ++ numbers.map((k, v) => s"  ${k}=${v}")).mkString("\n")

  private def key(i: Int): Bytes = Bytes(f"user${i}%010d")

  def main(args: Array[String]): Unit = println(run(parse(args.toSeq)).report)

  def run(o: Options): Result =
    val dir     = IOPath(o.dir.getOrElse(OltpTestDirs.newDir("replica-bench").toString))
    val objects = MemoryObjectStore()
    objects.beforeRequest =
      (req, _) =>
        if o.getMillis > 0 && (req == "get" || req == "getRange") then
          Thread.sleep(o.getMillis)
    val checkpoints = CheckpointStore(objects, ObjectUri("bench", "replicas"))
    val config      = OltpConfig().withMemtableBytes(o.memtableBytes)
    val store       = OltpStore.open(dir, config, checkpoints = Some(checkpoints))
    val server      = ReplicaServer.start(store)
    val uri         = s"http://127.0.0.1:${server.localPort}"
    try
      val value = Bytes(Array.fill[Byte](o.valueBytes)('x'.toByte))
      (0 until o.records)
        .grouped(1000)
        .foreach { batch =>
          val t = store.begin()
          batch.foreach(i => t.put(key(i), value))
          t.commit()
        }
      val loaded = store.currentVersion
      // Wait for a checkpoint holding most of the load
      val deadline = System.currentTimeMillis() + 120000
      while checkpoints.latest.forall(_.version < loaded / 2) &&
        System.currentTimeMillis() < deadline
      do
        Thread.sleep(100)
      val cp    = checkpoints.latest.getOrElse(Checkpoint(0, 0, IndexedSeq.empty))
      val reads = coldWarm(o, checkpoints, uri)
      val lag   = lagAndCommits(o, store, checkpoints, uri)
      Result(
        o,
        reads._1 ++ lag._1,
        Seq(
          "checkpoint.version" -> cp.version.toString,
          "checkpoint.runs"    -> cp.runs.size.toString,
          "checkpoint.bytes"   -> cp.runs.map(_.size).sum.toString,
          "loaded.version"     -> loaded.toString
        ) ++ reads._2 ++ lag._2
      )
    finally
      server.stop()
      store.close()
    end try

  end run

  private def coldWarm(
      o: Options,
      checkpoints: CheckpointStore,
      uri: String
  ): (Seq[Stat], Seq[(String, String)]) =
    val client = ReplicaClient(RemoteStore(uri), checkpoints)
    try
      val r                  = client.replica
      val v                  = r.appliedVersion
      val rnd                = ThreadLocalRandom.current()
      val keys               = Array.fill(o.reads)(rnd.nextInt(o.records))
      def time(i: Int): Long =
        val start = System.nanoTime()
        r.get(key(i), v)
        (System.nanoTime() - start) / 1000
      val cold    = keys.map(time)
      val fetched = r.cache.fetchedBytes
      val fetches = r.cache.fetches
      val warm    = keys.map(time)
      (
        Seq(stat("read-cold", cold), stat("read-warm", warm)),
        Seq(
          "cold.blocksFetched" -> fetches.toString,
          "cold.bytesFetched"  -> fetched.toString,
          "warm.blocksFetched" -> (r.cache.fetches - fetches).toString
        )
      )
    finally
      client.close()

  private def lagAndCommits(
      o: Options,
      store: OltpStore,
      checkpoints: CheckpointStore,
      uri: String
  ): (Seq[Stat], Seq[(String, String)]) =
    val clients = (0 until o.clients).map(_ => ReplicaClient(RemoteStore(uri), checkpoints))
    val watcher = ReplicaClient(RemoteStore(uri), checkpoints)
    try
      val endAt   = System.nanoTime() + TimeUnit.SECONDS.toNanos(o.seconds)
      val viaRep  = Array.fill(o.clients)(OltpBench.LongBuffer())
      val direct  = Array.fill(o.clients)(OltpBench.LongBuffer())
      val error   = AtomicReference[Throwable]()
      val done    = CountDownLatch(o.clients)
      val threads = (0 until o.clients).map { c =>
        val body: Runnable =
          () =>
            try
              val rnd     = ThreadLocalRandom.current()
              val session = clients(c).newSession()
              var n       = 0
              while System.nanoTime() < endAt do
                val k = key(rnd.nextInt(o.records))
                val v = Bytes(s"c${c}-${n}")
                if n % 2 == 0 then
                  val start = System.nanoTime()
                  try
                    val t = session.begin(clients(c).replica)
                    t.put(k, v)
                    session.commit(t)
                    viaRep(c).add((System.nanoTime() - start) / 1000)
                  catch
                    case e: WvletLangException if e.statusCode == StatusCode.COMMIT_CONFLICT =>
                      ()
                else
                  val start = System.nanoTime()
                  try
                    val t = store.begin()
                    t.put(k, v)
                    t.commit()
                    direct(c).add((System.nanoTime() - start) / 1000)
                  catch
                    case e: WvletLangException if e.statusCode == StatusCode.COMMIT_CONFLICT =>
                      ()
                n += 1
            catch
              case e: Throwable =>
                error.compareAndSet(null, e)
            finally
              done.countDown()
        Thread(body, s"replica-bench-${c}")
      }
      threads.foreach(_.start())
      val lags = OltpBench.LongBuffer()
      while done.getCount > 0 do
        val v     = store.currentVersion
        val start = System.nanoTime()
        watcher.replica.waitFor(v, 10000)
        lags.add((System.nanoTime() - start) / 1000)
        Thread.sleep(10)
      threads.foreach(_.join())
      Option(error.get()).foreach(e => throw e)
      (
        Seq(
          stat("replica-lag", lags.sorted),
          stat("commit-via-replica", viaRep.reduce(_ ++ _).sorted),
          stat("commit-direct", direct.reduce(_ ++ _).sorted)
        ),
        Seq("watcher.checkpointVersion" -> watcher.replica.checkpointVersion.toString)
      )
    finally
      (clients :+ watcher).foreach(_.close())
    end try

  end lagAndCommits

  private def stat(kind: String, xs: Array[Long]): Stat =
    val s                  = xs.sorted
    def p(q: Double): Long =
      if s.isEmpty then
        0
      else
        s(((s.length - 1) * q).round.toInt)
    Stat(kind, s.length, p(0.5), p(0.99))

end ReplicaBench
