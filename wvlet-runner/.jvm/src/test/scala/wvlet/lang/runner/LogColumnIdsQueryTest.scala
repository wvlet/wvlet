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

import wvlet.lang.embedded.WvletEmbed
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import scala.jdk.CollectionConverters.*

/** `reshape` of an L-Store table changes only its schema; queries read older files by column id */
class LogColumnIdsQueryTest extends UniTest:
  private def dataFiles(root: String): Int =
    val walk = Files.walk(Paths.get(root, "data"))
    try walk.iterator().asScala.count(_.toString.endsWith(".parquet"))
    finally walk.close()

  test("query, filter, and delete across a rename and an added column") {
    val e    = WvletEmbed.open(".")
    val root = s"target/engine-warehouse/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
    try
      e.query(s"create database '${root}' as prod")
      e.query("from [[1, 10, 'x'], [2, 20, 'y']] as t(id, n, note)\nsave to prod.events")
      e.query("reshape prod.events {\n  rename note as memo\n  add rank: int\n}")
      e.query("from [[3, 30, 'z', 7]] as t(id, n, memo, rank)\nappend to prod.events")
      dataFiles(root) shouldBe 2
      e.query("from prod.events where memo = 'y' select id").rows shouldBe Seq(Seq(2L))
      e.query("from prod.events where rank is null order by id select id, memo").rows shouldBe
        Seq(Seq(1L, "x"), Seq(2L, "y"))
      // The version before the reshape reads its own columns
      e.query("from prod.events at version 1 order by id select note").rows shouldBe
        Seq(Seq("x"), Seq("y"))
      e.query("from prod.events where memo = 'x'\ndelete")
      e.query("from prod.events order by id select id, memo, rank").rows shouldBe
        Seq(Seq(2L, "y", null), Seq(3L, "z", 7))
    finally
      e.close()
  }

end LogColumnIdsQueryTest
