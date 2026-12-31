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
package wvlet.lang.embedded

import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import scala.jdk.CollectionConverters.*
import scala.util.Using

class WvletEmbedCursorTest extends UniTest:
  private val lineitem = "spec/tpch/data/lineitem.parquet"
  private val query    =
    s"""from '${lineitem}'
       |select l_orderkey, l_linenumber, l_extendedprice, l_shipdate, l_comment, [l_linenumber, l_suppkey] as ids
       |order by l_orderkey, l_linenumber""".stripMargin

  private def withSpillingEngine[A](body: (WvletEmbed, Path) => A): A =
    val dir = Files.createTempDirectory("wvlet-result-spill")
    Using.resource(WvletEmbed.open()) { engine =>
      engine.setResultSpill(1L, Some(dir.toString))
      body(engine, dir)
    }

  private def spillFolders(dir: Path): Seq[Path] =
    Using.resource(Files.list(dir))(
      _.iterator().asScala.filter(_.getFileName.toString.startsWith("wvlet-spill-")).toList
    )

  test("should read a spilled result with the same rows as an in-memory one") {
    withSpillingEngine { (engine, dir) =>
      val expected = engine.query(query)
      val cursor   = engine.openQuery(query)
      spillFolders(dir).size shouldBe 1
      cursor.columns shouldBe expected.columns
      val rows = cursor.toIndexedSeq
      rows.size shouldBe expected.rowCount
      rows shouldBe expected.rows
      cursor.close()
      spillFolders(dir) shouldBe Nil
    }
  }

  test("should keep query results in memory") {
    withSpillingEngine { (engine, dir) =>
      engine.query(query).rowCount shouldBe 60175
      spillFolders(dir) shouldBe Nil
    }
  }

  test("should fail to read a cursor after the engine closed") {
    val dir    = Files.createTempDirectory("wvlet-result-spill")
    val engine = WvletEmbed.open()
    engine.setResultSpill(1L, Some(dir.toString))
    val cursor = engine.openQuery(query)
    cursor.next().size shouldBe 6
    engine.close()
    cursor.isClosed shouldBe true
    spillFolders(dir) shouldBe Nil
    intercept[WvletLangException] {
      cursor.next()
    }
  }

  test("should return only maxRows rows without spilling") {
    withSpillingEngine { (engine, dir) =>
      Using.resource(engine.openQuery(query, maxRows = 3)) { cursor =>
        cursor.toList.map(_.take(2)) shouldBe
          List(IndexedSeq(1L, 1L), IndexedSeq(1L, 2L), IndexedSeq(1L, 3L))
        spillFolders(dir) shouldBe Nil
      }
    }
  }

  test("should spool only the last query of a text") {
    withSpillingEngine { (engine, dir) =>
      Using.resource(
        engine.openQuery(s"from '${lineitem}'\nfrom 'spec/tpch/data/nation.parquet'")
      ) { cursor =>
        cursor.size shouldBe 25
        spillFolders(dir).size shouldBe 1
      }
      spillFolders(dir) shouldBe Nil
    }
  }

  test("should read a tested query in memory") {
    withSpillingEngine { (engine, dir) =>
      Using.resource(
        engine.openQuery("from 'spec/tpch/data/nation.parquet'\ntest _.size should be 25")
      ) { cursor =>
        cursor.size shouldBe 25
        spillFolders(dir) shouldBe Nil
      }
    }
  }

  test("should release the spooled result of a failed text") {
    withSpillingEngine { (engine, dir) =>
      // The save fails after the last query ran
      val e = intercept[WvletLangException] {
        engine.openQuery(s"from '${lineitem}'\nfrom [['x']] as t(s) select s::int as n save to t")
      }
      e.getMessage shouldContain "'x'"
      spillFolders(dir) shouldBe Nil
    }
  }

  test("should return at most maxRows rows of a query with a test, which reads every row") {
    Using.resource(WvletEmbed.open()) { engine =>
      val cursor = engine.openQuery(
        "from [[1], [2], [3], [4], [5]] as t(x)\ntest _.size should be 5",
        maxRows = 3
      )
      cursor.toIndexedSeq.size shouldBe 3
      cursor.close()
    }
  }

end WvletEmbedCursorTest
