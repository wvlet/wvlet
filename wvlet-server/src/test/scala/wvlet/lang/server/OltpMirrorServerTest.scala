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
package wvlet.lang.server

import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.oltp.connector.OltpConnectorFactory
import wvlet.uni.http.HttpServer
import wvlet.uni.test.UniTest

import java.io.IOException
import java.net.ServerSocket
import java.net.Socket
import java.nio.file.Files

/** The mirrors of a server's `oltp` connectors */
class OltpMirrorServerTest extends UniTest:

  test("should go on with a mirror when the server starts, before any query") {
    val dir  = Files.createTempDirectory("oltp-mirror-server").toRealPath()
    val lake = dir.resolve("lake").toString
    val app  = ConnectorConfig(
      name = "app",
      `type` = "oltp",
      properties = Map(
        "ddl"  -> "create table kv (k bigint primary key, v text);",
        "path" -> dir.resolve("app").toString
      )
    )
    val store = OltpConnectorFactory.create(app, WorkEnv(dir.toString))
    try
      val tx = store.keyedTables.get.begin()
      (1L to 3L).foreach(k => tx.put("kv", Array(k, s"v${k}")))
      tx.commit()
    finally
      store.close()

    val mirrored = app.copy(properties = app.properties + ("mirror" -> lake))
    // A mirror that can't open doesn't keep the server from starting
    val broken  = mirrored.copy(name = "broken", properties = Map("mirror" -> lake))
    val profile = Profile(
      name = "test",
      connectors = Seq(
        ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true),
        broken,
        mirrored
      )
    )

    def rows: Long =
      if !Files.exists(dir.resolve("lake")) then
        0L
      else
        val w = new LogWarehouse(lake, LogWarehouse.openOrCreate(lake))
        if w.catalog.latest.tableNamed("kv").isEmpty then
          0L
        else
          w.table("kv").scan(ScanSpec()).map(_.size.toLong).sum

    WvletServer
      .testDesign(
        WvletServerConfig(
          workDir = dir.toString,
          jobsDir = Some(dir.resolve("jobs").toString),
          projectsDir = Some(dir.resolve("projects").toString)
        )
      )
      .bindInstance[Profile](profile)
      .withSession { session =>
        session.build[HttpServer]
        val deadline = System.currentTimeMillis() + 60000
        while rows < 3 && System.currentTimeMillis() < deadline do
          Thread.sleep(20)
        rows shouldBe 3L
      }
  }

  test("should run the log node of a replicated store when the server starts, before any query") {
    val dir   = Files.createTempDirectory("oltp-node-server").toRealPath()
    val ports = Seq
      .fill(3)(ServerSocket(0))
      .map { s =>
        val p = s.getLocalPort
        s.close()
        p
      }
    val urls = ports.map(p => s"http://127.0.0.1:${p}")
    val app  = ConnectorConfig(
      name = "app",
      `type` = "oltp",
      properties = Map(
        "ddl"           -> "create table kv (k bigint primary key, v text);",
        "path"          -> dir.resolve("app").toString,
        "logNodes"      -> urls.mkString(","),
        "logNode"       -> urls.head,
        "sharedStorage" -> "s3://bucket/app",
        // Nothing listens there, which must not keep the server from starting
        "s3Endpoint"  -> urls.last,
        "s3Region"    -> "us-east-1",
        "s3PathStyle" -> "true",
        "s3Anonymous" -> "true"
      )
    )
    def isListening: Boolean =
      try
        Socket("127.0.0.1", ports.head).close()
        true
      catch
        case _: IOException =>
          false

    WvletServer
      .testDesign(
        WvletServerConfig(
          workDir = dir.toString,
          jobsDir = Some(dir.resolve("jobs").toString),
          projectsDir = Some(dir.resolve("projects").toString)
        )
      )
      .bindInstance[Profile](
        Profile(
          name = "test",
          connectors = Seq(ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true), app)
        )
      )
      .withSession { session =>
        session.build[HttpServer]
        val deadline = System.currentTimeMillis() + 30000
        while !isListening && System.currentTimeMillis() < deadline do
          Thread.sleep(20)
        isListening shouldBe true
      }
    // The server closed it
    isListening shouldBe false
  }

end OltpMirrorServerTest
