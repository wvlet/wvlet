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
package wvlet.lang.oltp

import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.test.UniTest

/** Not on Scala Native, whose heap has no room for large arrays after this log */
class LongLogTest extends UniTest:
  private def records(vs: Range, bytes: Int): IndexedSeq[TxnRecord] = vs.map(v =>
    TxnRecord(v.toLong, IndexedSeq(Write(Bytes(s"k${v}"), Some(Bytes.wrap(Array.fill(bytes)(1))))))
  )

  test("should send and read a long log in parts, over HTTP too") {
    val root    = OltpTestDirs.newDir("parts")
    val nodes   = (0 until 3).map(i => LogNode(i, root / s"node-${i}"))
    val servers = nodes.map(n => LogNodeServer.start(n))
    val largest = java.util.concurrent.atomic.AtomicLong()
    val clients = servers
      .zipWithIndex
      .map { (s, i) =>
        val remote = RemoteLogNode(i, s"http://127.0.0.1:${s.localPort}")
        new LogNodeClient:
          export remote.{info, seal, truncateBefore}
          override def id: Int                              = i
          private def seen(rs: IndexedSeq[TxnRecord]): Unit = largest.accumulateAndGet(
            rs.map(TxnRecordCodec.encodedSize(_).toLong).sum,
            _ max _
          )
          override def read(to: LogEpoch, version: Long, maxBytes: Long) =
            val rs = remote.read(to, version, maxBytes)
            seen(rs)
            rs
          override def deliver(to: LogEpoch, part: LogPart) =
            seen(part.records)
            remote.deliver(to, part)
      }
    val archive = LogArchive(MemoryObjectStore(), ObjectUri("test", "parts"))
    val a       = ReplicatedCommitLog.open(clients, archive, "a")
    // 60 MB, and a record that is larger than a part
    (1 to 6).foreach(g => a.append(records((g * 10 - 9) to g * 10, bytes = 1 << 20)))
    a.append(records(61 to 61, bytes = 20 << 20))
    a.close()
    largest.set(0)
    val b = ReplicatedCommitLog.open(clients, archive, "b")
    b.lastVersion shouldBe 61L
    b.readFrom(1).map(_.version).toList shouldBe (1L to 61L).toList
    b.close()
    nodes.foreach(n => (n.epoch, n.length) shouldBe (2L, 61L))
    (largest.get < (21L << 20)) shouldBe true
    servers.foreach(_.stop())
    nodes.foreach(_.close())
  }

end LongLogTest
