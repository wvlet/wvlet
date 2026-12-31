/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.oltp.bench

import wvlet.lang.lstore.MemoryObjectStore
import wvlet.lang.oltp.*
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

/**
  * How long a store takes to open on a machine with an empty folder, after histories of different
  * lengths over the same rows. Arguments: a folder, the milliseconds of an object-store request,
  * the number of rows, and then how many updates each history has.
  */
object SharedOpenBench:
  private val rowsPerCommit = 100
  private val clientCount   = 32
  private val config        = OltpConfig()
    .withMemtableBytes(4L << 20)
    .withCheckpointRetention(CheckpointRetention(graceMillis = 0, leaseMillis = 1))

  def main(args: Array[String]): Unit =
    val rows = args(2).toInt
    args.drop(3).foreach(n => run(IOPath.parse(args(0)), args(1).toLong, rows, n.toInt))

  private def millis(body: => Unit): Double =
    val t = System.nanoTime()
    body
    (System.nanoTime() - t) / 1e6

  private def run(dir: IOPath, requestMillis: Long, rows: Int, updates: Int): Unit =
    val objects = MemoryObjectStore()
    val nodes   = (0 until 3).map(i => LogNode(i, dir / s"node-${i}"))
    val archive = LogArchive(objects, ObjectUri("bench", "log"))
    def open(name: String, config: OltpConfig = config): OltpStore = OltpStore.openShared(
      dir / name,
      ReplicatedCommitLog.open(nodes, archive, name),
      objects,
      ObjectUri("bench", "store"),
      config
    )
    def key(i: Int) = Bytes(f"row-${i}%09d")
    val a           = open("a")
    // Each client has rows of its own, so none conflicts
    val clients = (0 until clientCount).map { c =>
      val random = java.util.Random(c)
      val mine   =
        Iterator.range(c, rows, clientCount) ++
          Iterator.fill(updates / clientCount)(random.nextInt(rows / clientCount) * clientCount + c)
      Thread(() =>
        mine
          .grouped(rowsPerCommit)
          .foreach { g =>
            val t = a.begin()
            g.foreach(i => t.put(key(i), Bytes(f"${random.nextLong()}%0100d")))
            t.commit()
          }
      )
    }
    clients.foreach(_.start())
    clients.foreach(_.join())
    while archive.claimOf(archive.latestEpoch).checkpoints.isEmpty do
      Thread.sleep(10)
    Thread.sleep(2000)
    val replayed = a.currentVersion - a.stats.lsm.flushedVersion
    a.close()
    objects.beforeRequest = (_, _) => Thread.sleep(requestMillis)
    val opens = (1 to 5).map { i =>
      objects.resetRequests()
      var b       = Option.empty[OltpStore]
      val opening = millis {
        b = Some(open(s"b${i}"))
      }
      val requests = objects.requests.values.sum
      val read     = millis(b.get.get(key(rows / 2), b.get.currentVersion).get)
      b.get.close()
      (opening, requests, read)
    }
    objects.beforeRequest = (_, _) => ()
    val stored = objects.list(ObjectUri("bench", "")).map(_.size).sum >> 20
    println(
      f"updates=${updates}%d commits=${a.currentVersion}%d stored=${stored}%d MB " +
        f"replayed=${replayed}%d open ms: ${opens.map(o => f"${o._1}%.0f").mkString(" ")} " +
        s"requests: ${opens.map(_._2).mkString(" ")} " +
        s"first read ms: ${opens.map(o => f"${o._3}%.0f").mkString(" ")}"
    )
    nodes.foreach(_.close())
    FileSystem.deleteRecursively(dir)

  end run

end SharedOpenBench
