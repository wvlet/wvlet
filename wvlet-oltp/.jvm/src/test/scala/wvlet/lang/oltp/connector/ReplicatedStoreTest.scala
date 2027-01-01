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
package wvlet.lang.oltp.connector

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.lang.oltp.HeldLog
import wvlet.lang.oltp.LogArchive
import wvlet.lang.oltp.LogEpoch
import wvlet.lang.oltp.OltpConfig
import wvlet.lang.oltp.RemoteLogNode
import wvlet.lang.oltp.table.TableDdl
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.test.UniTest

import java.net.ServerSocket
import java.nio.file.Files
import scala.collection.mutable.ListBuffer
import scala.concurrent.duration.*
import scala.util.Using

class ReplicatedStoreTest extends UniTest:
  private val ddl = "create table kv (k bigint primary key, v text);"

  private def freePorts(n: Int): Seq[Int] =
    val sockets = Seq.fill(n)(ServerSocket(0))
    try sockets.map(_.getLocalPort)
    finally sockets.foreach(_.close())

  private class Servers(takeover: FiniteDuration = 1.second, storeMillis: Long = 0)
      extends AutoCloseable:
    private val started = ListBuffer.empty[ReplicatedStore]
    private val dir     = Files.createTempDirectory("replicated-store")
    private val objects = MemoryObjectStore(beforeRequest =
      (name, uri) =>
        Thread.sleep(storeMillis)
        beforeRequest(name, uri)
    )

    @volatile
    var beforeRequest: (String, ObjectUri) => Unit = (_, _) => ()

    val archive = LogArchive(objects, ObjectUri("test", "app/log"))
    val urls    = freePorts(3).map(p => s"http://127.0.0.1:${p}")

    /** The epoch of the last writer */
    def epoch: Long = archive.claimOf(archive.latestEpoch).epoch

    def start(i: Int, ddl: String = ddl): ReplicatedStore =
      val s = ReplicatedStore(
        dir.resolve(s"server-${i}").toString,
        TableDdl.parse(ddl),
        OltpConfig(),
        Replication(urls, urls(i), "s3://unused/app", Some("secret"), takeover),
        (objects, ObjectUri("test", "app"))
      )
      started += s
      s

    /** Also those that a failed test leaves running, which would disturb the next ones */
    override def close(): Unit = started.foreach(_.close())

  end Servers

  private def connector(s: ReplicatedStore) = OltpConnector(
    "app",
    () => s.begin(),
    s.tables,
    () => ()
  )

  private def put(s: ReplicatedStore, k: Long, v: String): Long =
    val tx = connector(s).keyedTables.get.begin()
    tx.put("kv", Array(k, v))
    tx.commit()

  private def rows(s: ReplicatedStore): Seq[(Any, Any)] =
    val tx = connector(s).keyedTables.get.begin()
    try tx.scan("kv").map(r => (r(0), r(1))).toList
    finally tx.rollback()

  private def writerOf(servers: Seq[ReplicatedStore]): ReplicatedStore =
    val deadline = System.nanoTime() + 60.seconds.toNanos
    while !servers.exists(_.isWriter) do
      if System.nanoTime() > deadline then
        fail("No server became the writer")
      Thread.sleep(10)
    servers.find(_.isWriter).get

  test("should go on with every commit on another server when the writer stops") {
    Using.resource(Servers()) { c =>
      val servers = (0 to 2).map(c.start(_))
      val first   = writerOf(servers)
      (1L to 20L).foreach(k => put(first, k, s"v${k}"))
      val others = servers.filterNot(_ eq first)
      // Only the writer answers, and the others tell where it is once they know
      def refusal = intercept[WvletLangException](rows(others.head))
      HeldLog.eventually("The standby doesn't know the writer")(
        refusal.getMessage.contains(c.urls(servers.indexOf(first)))
      )
      refusal.statusCode shouldBe StatusCode.UNEXPECTED_STATE

      first.close()
      val second = writerOf(others)
      rows(second) shouldBe (1L to 20L).map(k => (k, s"v${k}"))
      put(second, 21L, "v21")

      // The first server comes back as a standby, and takes over in turn
      val back = c.start(servers.indexOf(first))
      Thread.sleep(2500)
      back.isWriter shouldBe false
      second.isWriter shouldBe true
      second.close()
      val rest  = back +: others.filterNot(_ eq second)
      val third = writerOf(rest)
      rows(third).size shouldBe 21
      put(third, 22L, "v22")
    }
  }

  test("should not fight over the store when the shared storage is slow") {
    Using.resource(Servers(storeMillis = 300)) { c =>
      val servers = (0 to 2).map(c.start(_))
      val first   = writerOf(servers)
      put(first, 1L, "v1")
      val (epoch, claims) = (c.epoch, c.archive.latestEpoch)
      epoch shouldBe 1L
      first.close()
      val second = writerOf(servers.filterNot(_ eq first))
      rows(second) shouldBe Seq((1L, "v1"))
      // The first writer took claims for its checkpoint, too. No other server tried
      c.epoch > claims shouldBe true
      (epoch + 1 to c.archive.latestEpoch).map(c.archive.claimOf(_).epoch).toSet.size <= 2 shouldBe
        true
    }
  }

  test("should take over from a server that claimed an epoch and died") {
    Using.resource(Servers()) { c =>
      val servers = (0 to 2).map(c.start(_))
      val first   = writerOf(servers)
      put(first, 1L, "v1")
      first.close()
      // It died before a node heard of it
      val gone  = c.archive.claimNext("gone")(IndexedSeq.empty)._1
      val began = System.nanoTime()
      val rest  = servers.filterNot(_ eq first)
      rows(writerOf(rest)) shouldBe Seq((1L, "v1"))
      c.epoch shouldBe gone + 1
      // The silence of the first writer, and then as long for the one that claimed
      (System.nanoTime() - began).nanos >= 1800.millis shouldBe true
    }
  }

  test("should not take the place of a server that just took over") {
    Using.resource(Servers()) { c =>
      val servers = (0 to 2).map(c.start(_))
      val first   = writerOf(servers)
      put(first, 1L, "v1")
      val nodes = c.urls.zipWithIndex.map((u, i) => RemoteLogNode(i, u, token = Some("secret")))
      val lock  = Object()
      // The claim of the other server, and when the nodes heard of it
      @volatile
      var other = Option.empty[(Long, Long)]
      @volatile
      var claimedAt = 0L
      // It takes over right after a standby saw the silence, before that one looks for claims
      c.beforeRequest =
        (name, uri) =>
          if name == "list" && uri.key.contains("/epochs") then
            lock.synchronized {
              if other.isEmpty then
                other = Some((0L, 0L))
                val (epoch, claim) = c.archive.claimNext("other")(IndexedSeq.empty)
                nodes.foreach(n => scala.util.Try(n.seal(LogEpoch(claim.group, epoch))))
                other = Some((epoch, System.nanoTime()))
                // The standbys' watches hear of the epoch
                Thread.sleep(300)
            }
          else if name == "putIfAbsent" && uri.key.contains("/epochs/") then
            other.filter(_._2 > 0 && claimedAt == 0).foreach(_ => claimedAt = System.nanoTime())
      first.close()
      val rest   = servers.filterNot(_ eq first)
      val second = writerOf(rest)
      c.beforeRequest = (_, _) => ()
      c.epoch shouldBe other.get._1 + 1
      // The other one had its time before anyone claimed the next epoch
      (claimedAt - other.get._2).nanos >= 900.millis shouldBe true
      rows(second) shouldBe Seq((1L, "v1"))
      nodes.foreach(_.close())
    }
  }

  test("should go on with two servers after a takeover that reached only one node") {
    Using.resource(Servers()) { c =>
      val servers = (0 to 2).map(c.start(_))
      val first   = writerOf(servers)
      put(first, 1L, "v1")
      val Seq(b, d) = servers.filterNot(_ eq first)
      // Another server claimed an epoch, reached the node of b, and died
      val (epoch, claim) = c.archive.claimNext("gone")(IndexedSeq.empty)
      val node           = RemoteLogNode(0, c.urls(servers.indexOf(b)), token = Some("secret"))
      node.seal(LogEpoch(claim.group, epoch)).isDefined shouldBe true
      node.close()
      Thread.sleep(1500)
      put(first, 2L, "v2")
      d.close()
      val deadline = System.nanoTime() + 20.seconds.toNanos
      while c.epoch <= epoch && System.nanoTime() < deadline do
        Thread.sleep(20)
      c.epoch > epoch shouldBe true
      rows(writerOf(Seq(first, b))) shouldBe Seq((1L, "v1"), (2L, "v2"))
    }
  }

  test("should not write with only one server left") {
    Using.resource(Servers()) { c =>
      val servers = (0 to 2).map(c.start(_))
      val first   = writerOf(servers)
      put(first, 1L, "v1")
      servers.filterNot(_ eq first).foreach(_.close())
      // It can't know whether the others follow a new writer
      val deadline = System.nanoTime() + 20.seconds.toNanos
      while first.isWriter && System.nanoTime() < deadline do
        Thread.sleep(10)
      first.isWriter shouldBe false
      intercept[WvletLangException](rows(first)).statusCode shouldBe StatusCode.UNEXPECTED_STATE
    }
  }

  private val twoValues = "create table kv (k bigint primary key, a bigint, b bigint);"
  private val dropped   = "create table kv (k bigint primary key, b bigint);"

  private def putTwo(s: ReplicatedStore): Unit =
    val tx = connector(s).keyedTables.get.begin()
    tx.put("kv", Array(1L, 10L, 20L))
    tx.commit()

  private def values(s: ReplicatedStore): Seq[Seq[Any]] =
    val tx = connector(s).keyedTables.get.begin()
    try tx.scan("kv").map(_.toSeq).toList
    finally tx.rollback()

  test("should refuse columns that the rows weren't written with, and name one") {
    Using.resource(Servers()) { c =>
      val servers = (0 to 2).map(c.start(_, twoValues))
      putTwo(writerOf(servers))
      servers.foreach(_.close())

      val changed = (0 to 2).map(c.start(_, dropped))
      // Each keeps the reason while the others claim epochs and fail, too
      HeldLog.eventually("Not every server names the column")(
        changed.exists(_.isWriter) ||
          changed.forall(s =>
            intercept[WvletLangException](s.begin()).getMessage.contains("kv.b is where")
          )
      )
      changed.exists(_.isWriter) shouldBe false
      changed.foreach(_.close())

      // The rows are as they were
      values(writerOf((0 to 2).map(c.start(_, twoValues)))) shouldBe Seq(Seq(1L, 10L, 20L))
    }
  }

  test("should open on a server with the right columns when another one has wrong columns") {
    Using.resource(Servers()) { c =>
      val servers = (0 to 2).map(c.start(_, twoValues))
      putTwo(writerOf(servers))
      servers.foreach(_.close())

      // Two with the wrong columns make a majority, and try first
      val wrong = (0 to 1).map(c.start(_, dropped))
      HeldLog.eventually("No server was refused")(
        wrong.exists(s => intercept[WvletLangException](s.begin()).getMessage.contains("kv.b"))
      )
      val right = c.start(2, twoValues)
      writerOf(wrong :+ right) shouldBeTheSameInstanceAs right
      values(right) shouldBe Seq(Seq(1L, 10L, 20L))
      HeldLog.eventually("The others don't name the writer")(
        wrong.forall(s => intercept[WvletLangException](s.begin()).getMessage.contains(c.urls(2)))
      )
    }
  }

  test("should take columns that the rows can be read with") {
    Using.resource(Servers()) { c =>
      val servers = (0 to 2).map(c.start(_, twoValues))
      putTwo(writerOf(servers))
      servers.foreach(_.close())
      val renamed = "create table kv (k bigint primary key, x bigint);"
      val again   = (0 to 2).map(c.start(_, renamed))
      values(writerOf(again)) shouldBe Seq(Seq(1L, 10L))
      again.foreach(_.close())
      // The new columns are the recorded ones now
      val old = (0 to 2).map(c.start(_, twoValues))
      HeldLog.eventually("No server names the column")(
        old.exists(s =>
          s.isWriter || intercept[WvletLangException](s.begin()).getMessage.contains("kv.b")
        )
      )
      old.exists(_.isWriter) shouldBe false
    }
  }

  private def replication(props: (String, Any)*): Option[Replication] = OltpConnectorFactory
    .replicationOf(ConnectorConfig(name = "app", `type` = "oltp", properties = props.toMap))

  private val valid: Map[String, Any] = Map(
    "logNodes"      -> "http://db1:7070, http://db2:7070,http://DB3:7070/",
    "logNode"       -> "http://db3:7070",
    "sharedStorage" -> "s3://bucket/app",
    "logToken"      -> "secret-1"
  )

  test("should read the settings of a replicated store") {
    replication("path" -> "data") shouldBe None
    val r = replication(valid.toSeq*).get
    r.nodes shouldBe Seq("http://db1:7070", "http://db2:7070", "http://db3:7070")
    r.takeover shouldBe 10.seconds
    r.toString.contains("secret-1") shouldBe false
    replication((valid + ("takeover" -> "3s")).toSeq*).get.takeover shouldBe 3.seconds
    replication((valid + ("logNodes" -> r.nodes)).toSeq*).get.nodes shouldBe r.nodes
  }

  test("should refuse settings that can't work") {
    def refused(props: Map[String, Any], message: String): Unit =
      val e = intercept[WvletLangException](replication(props.toSeq*))
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage shouldContain message
      e.getMessage.contains("secret-1") shouldBe false

    refused(valid - "logNode", "no logNode")
    refused(valid - "sharedStorage", "no sharedStorage")
    refused(valid - "logToken", "no logToken")
    refused(valid - "logNodes", "no logNodes")
    refused(valid + ("logNode"  -> "http://db4:7070"), "isn't one of")
    refused(valid + ("logNodes" -> "http://db1:7070,http://db3:7070"), "3 or 5")
    refused(valid + ("logNodes" -> "http://db1,http://db2,http://db3"), "isn't like")
    refused(valid + ("logNodes" -> "http://a:secret-1@db1:7070"), "isn't like")
    // The nodes don't speak TLS
    refused(
      valid + ("logNodes" -> "https://db1:7070,https://db2:7070,https://db3:7070"),
      "isn't like"
    )
    refused(valid + ("takeover" -> "10ms"), "takeover")
    def create(props: Map[String, Any]) = OltpConnectorFactory.create(
      ConnectorConfig(name = "app", `type` = "oltp", properties = props + ("ddl" -> ddl)),
      WorkEnv()
    )
    intercept[WvletLangException](create(valid)).getMessage shouldContain "need a path"
    intercept[WvletLangException](create(valid + ("path" -> "x") + ("mirror" -> "y")))
      .getMessage shouldContain "mirror"
  }

  test("should not mix the folder of a single server with one of several") {
    val dir              = Files.createTempDirectory("replicated-mix").toString
    def local(p: String) = OltpConnectorFactory.create(
      ConnectorConfig(name = "app", `type` = "oltp", properties = Map("ddl" -> ddl, "path" -> p)),
      WorkEnv()
    )
    local(s"${dir}/single").close()
    val urls            = freePorts(3).map(p => s"http://127.0.0.1:${p}")
    def open(p: String) = ReplicatedStore(
      p,
      TableDdl.parse(ddl),
      OltpConfig(),
      Replication(urls, urls.head, "s3://unused/app", None),
      (MemoryObjectStore(), ObjectUri("test", "app"))
    )
    intercept[WvletLangException](open(s"${dir}/single")).getMessage shouldContain "single server"
    // The refusal gave the folder back
    local(s"${dir}/single").close()
    open(s"${dir}/several").close()
    intercept[WvletLangException](local(s"${dir}/several")).getMessage shouldContain "logNodes"
  }

end ReplicatedStoreTest
