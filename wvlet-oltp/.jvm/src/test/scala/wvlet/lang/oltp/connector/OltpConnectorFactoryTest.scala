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
import wvlet.uni.test.UniTest

class OltpConnectorFactoryTest extends UniTest:
  private def connector(props: (String, String)*) = OltpConnectorFactory.create(
    ConnectorConfig(
      name = "app",
      `type` = "oltp",
      properties = Map("ddl" -> "create table t (id bigint primary key, v bigint);") ++ props
    ),
    WorkEnv()
  )

  // Write skew: each transaction reads both rows and writes the one the other didn't
  private def writeSkewCommits(props: (String, String)*): Boolean =
    val c     = connector(props*)
    val store = c.keyedTables.get
    try
      val load = store.begin()
      load.put("t", Array[Any](1L, 0L))
      load.put("t", Array[Any](2L, 0L))
      load.commit()
      val a = store.begin()
      val b = store.begin()
      Seq(a, b).foreach(t => Seq(1L, 2L).foreach(k => t.get("t", Seq(k))))
      a.put("t", Array[Any](1L, 1L))
      b.put("t", Array[Any](2L, 1L))
      a.commit()
      try
        b.commit()
        true
      catch
        case e: WvletLangException if e.statusCode == StatusCode.COMMIT_CONFLICT =>
          false
    finally
      c.close()

  test("should run transactions under SSI by default") {
    writeSkewCommits() shouldBe false
  }

  test("should run transactions under the isolation property") {
    writeSkewCommits("isolation" -> "si") shouldBe true
    writeSkewCommits("isolation" -> "SSI") shouldBe false
  }

  test("should reject an unknown isolation") {
    val e = intercept[WvletLangException](connector("isolation" -> "read committed"))
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  test("should take the buffer's size, and reject one it can't read") {
    connector("buffer" -> "512MB").close()
    connector("buffer" -> "2 gb").close()
    for v <- Seq("512", "0MB", "1.5GB", "-1GB", "lots") do
      val e = intercept[WvletLangException](connector("buffer" -> v))
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage shouldContain "512MB"
  }

end OltpConnectorFactoryTest
