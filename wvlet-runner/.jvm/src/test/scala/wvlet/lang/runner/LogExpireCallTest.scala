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
package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.embedded.WvletEmbed
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import java.nio.file.attribute.FileTime
import java.time.Instant
import java.time.temporal.ChronoUnit
import scala.jdk.CollectionConverters.*

/** `call set_retention(...)`, `call expire()`, and reads of expired versions */
class LogExpireCallTest extends UniTest:
  private def newWarehouse(): String =
    s"target/engine-warehouse/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"

  private def dataFiles(root: String): Int =
    val walk = Files.walk(Paths.get(root, "data"))
    try walk.iterator().asScala.count(_.toString.endsWith(".parquet"))
    finally walk.close()

  // A database `prod` whose table `daily` an ETL loop replaced five times
  private def withProd[A](body: (WvletEmbed, String) => A): A =
    val e    = WvletEmbed.open(".")
    val root = newWarehouse()
    try
      e.query(s"create database '${root}' as prod")
      for i <- 1 to 5 do
        e.query(s"from [[${i}]] as t(id)\nsave to prod.main.daily")
      body(e, root)
    finally
      e.close()

  private def call(e: WvletEmbed, q: String): String =
    val rows = e.query(s"${q}\nselect tool, status, content").rows
    rows.size shouldBe 1
    rows.head(1) shouldBe "ok"
    rows.head(2).toString

  test("keep only the retained copies of a table that a save to loop replaces") {
    withProd { (e, root) =>
      dataFiles(root) shouldBe 5
      // The default policy keeps 7 days: nothing expires yet
      call(e, "call prod.expire()") shouldContain "\"floor\":1"
      dataFiles(root) shouldBe 5
      call(e, "call prod.set_retention(days: 0, versions: 2)") shouldBe
        """{"days":0.0,"versions":2,"dropped_days":7.0}"""
      val content = call(e, "call prod.expire()")
      content shouldContain "\"floor\":4"
      content shouldContain "\"table\":\"daily\",\"versions\":3,\"files\":3"
      dataFiles(root) shouldBe 2
      e.query("from prod.daily at version 4").rows shouldBe Seq(Seq(4L))
      e.query("from prod.daily").rows shouldBe Seq(Seq(5L))
    }
  }

  test("remove garbage with call remove_orphans() and report it from call expire()") {
    withProd { (e, root) =>
      // A data file written before a crash, too recent to be garbage yet
      Files.write(Paths.get(root, "data", "crashed.parquet"), Array[Byte](1))
      call(e, "call prod.remove_orphans()") shouldBe
        """{"orphan_files":0,"orphan_bytes":0,"staging":0,"branches":0}"""
      call(e, "call prod.expire()") shouldContain "\"orphan_files\":0"
      dataFiles(root) shouldBe 6
      // Past the grace period of 3 days
      def writeOld(): Unit =
        val old = Files.write(Paths.get(root, "data", "old.parquet"), Array[Byte](1))
        Files.setLastModifiedTime(old, FileTime.from(Instant.now().minus(4, ChronoUnit.DAYS)))
      writeOld()
      call(e, "call prod.remove_orphans()") shouldBe
        """{"orphan_files":1,"orphan_bytes":1,"staging":0,"branches":0}"""
      dataFiles(root) shouldBe 6
      writeOld()
      call(e, "call prod.expire()") shouldContain "\"orphan_files\":1"
      dataFiles(root) shouldBe 6
      e.query("from prod.daily").rows shouldBe Seq(Seq(5L))
    }
  }

  test("fail a read below the floor with VERSION_EXPIRED and mark expired versions") {
    withProd { (e, _) =>
      call(e, "call prod.set_retention(days: 0, versions: 1)")
      call(e, "call prod.expire()")
      val ex = intercept[WvletLangException] {
        e.query("from prod.daily at version 2").rows
      }
      ex.statusCode shouldBe StatusCode.VERSION_EXPIRED
      ex.getMessage shouldContain "the oldest readable version is 5"
      e.query("use prod")
      e.query("show versions in daily\nselect version, expired, row_count").rows shouldBe
        Seq(
          Seq(5L, false, 1L),
          Seq(4L, true, null),
          Seq(3L, true, null),
          Seq(2L, true, null),
          Seq(1L, true, null)
        )
    }
  }

  test("keep more versions of a table with its own policy") {
    withProd { (e, root) =>
      call(e, "call prod.set_retention(days: 0, versions: 1)")
      call(e, "call prod.set_retention(table: 'daily', versions: 3)") shouldBe
        """{"days":0.0,"versions":3,"table":"daily"}"""
      call(e, "call prod.expire()")
      // The property change is version 6; the table's last three versions are 4, 5, and 6
      dataFiles(root) shouldBe 2
      e.query("from prod.daily at version 4").rows shouldBe Seq(Seq(4L))
    }
  }

  test("reject bad arguments") {
    withProd { (e, _) =>
      intercept[WvletLangException](call(e, "call prod.expire(1)")).statusCode shouldBe
        StatusCode.INVALID_ARGUMENT
      intercept[WvletLangException](call(e, "call prod.set_retention(weeks: 1)"))
        .getMessage shouldContain "no argument weeks"
      intercept[WvletLangException](call(e, "call prod.set_retention(versions: 0)"))
        .getMessage shouldContain "at least one version"
    }
  }

end LogExpireCallTest
