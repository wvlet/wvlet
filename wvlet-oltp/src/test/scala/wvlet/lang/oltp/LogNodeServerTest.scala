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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.http.HttpException
import wvlet.uni.io.FileSystem
import wvlet.uni.test.UniTest

class LogNodeServerTest extends UniTest:
  private def statusOf(body: => Any): StatusCode = intercept[WvletLangException](body).statusCode

  test("should answer only requests with the token") {
    val dir     = OltpTestDirs.newDir("token")
    val nodes   = (0 until 3).map(i => LogNode(i, dir / s"node-${i}"))
    val servers = nodes.map(n => LogNodeServer.start(n, token = Some("secret-1")))
    def clients(token: Option[String]) = servers
      .zipWithIndex
      .map((s, i) => RemoteLogNode(i, s"http://127.0.0.1:${s.localPort}", token = token))
    try
      val archive = LogArchive(MemoryObjectStore(), ObjectUri("test", "log"))
      val log     = ReplicatedCommitLog.open(clients(Some("secret-1")), archive, "a")
      log.append(IndexedSeq(TxnRecord(1, IndexedSeq(Write(Bytes("k"), Some(Bytes("v")))))))
      log.close()
      val epoch = LogEpoch(log.writer.group, 9)
      // None, another one, a part of it, and a longer one
      Seq(None, Some("secret-2"), Some("secret-"), Some("secret-11"), Some("")).foreach { t =>
        val c = clients(t).head
        Seq[() => Any](
          () => c.info(),
          () => c.seal(epoch),
          () => c.read(epoch, 1, 1000),
          () => c.deliver(epoch, LogPart(0, false, 0, IndexedSeq.empty)),
          () => c.truncateBefore(epoch, 2)
        ).foreach { call =>
          val e = intercept[HttpException](call())
          e.getMessage shouldContain "The token is missing or wrong"
          e.getMessage.contains("secret") shouldBe false
        }
        c.close()
      }
      // None of them sealed the node or changed its log
      nodes.head.epoch shouldBe 1L
      clients(Some("secret-1")).head.info().group shouldBe Some(log.writer.group)
    finally
      servers.foreach(_.stop())
      nodes.foreach(_.close())
      FileSystem.deleteRecursively(dir)
  }

  test("should not listen for other hosts without a token") {
    val dir  = OltpTestDirs.newDir("no-token")
    val node = LogNode(0, dir)
    try
      statusOf(LogNodeServer.start(node, host = "0.0.0.0")) shouldBe StatusCode.INVALID_ARGUMENT
      statusOf(LogNodeServer.start(node, token = Some(" "))) shouldBe StatusCode.INVALID_ARGUMENT
      LogNodeServer.start(node, host = "0.0.0.0", token = Some("t")).stop()
    finally
      node.close()
      FileSystem.deleteRecursively(dir)
  }

end LogNodeServerTest
