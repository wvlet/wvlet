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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import scala.jdk.CollectionConverters.*
import scala.util.Using

class WvletEmbedStreamTest extends UniTest:
  private val lineitem = "spec/tpch/data/lineitem.parquet"
  private val query    =
    s"""from '${lineitem}'
       |select l_orderkey, l_linenumber, l_extendedprice, l_shipdate, l_comment, [l_linenumber, l_suppkey] as ids
       |order by l_orderkey, l_linenumber""".stripMargin

  // Billions of rows: only a streamed result returns before it ends
  private val endless =
    s"from '${lineitem}' as a join '${lineitem}' as b on a.l_orderkey < b.l_orderkey"

  private def withSpillingEngine[A](body: (WvletEmbed, Path) => A): A =
    val dir = Files.createTempDirectory("wvlet-result-stream")
    Using.resource(WvletEmbed.open()) { engine =>
      engine.setResultSpill(1L, Some(dir.toString))
      body(engine, dir)
    }

  private def spillFolders(dir: Path): Seq[Path] =
    Using.resource(Files.list(dir))(
      _.iterator().asScala.filter(_.getFileName.toString.startsWith("wvlet-spill-")).toList
    )

  test("should stream the same rows as a spooled result without writing to disk") {
    withSpillingEngine { (engine, dir) =>
      val expected = engine.query(query)
      Using.resource(engine.openQuery(query, stream = true)) { cursor =>
        cursor.columns shouldBe expected.columns
        cursor.toIndexedSeq shouldBe expected.rows
        spillFolders(dir) shouldBe Nil
      }
    }
  }

  test("should return the first rows of a query before it ends, and stop it on close") {
    Using.resource(WvletEmbed.open()) { engine =>
      val cursor = engine.openQuery(endless, stream = true)
      cursor.take(3).size shouldBe 3
      cursor.close()
      engine.query("from 'spec/tpch/data/nation.parquet'").rowCount shouldBe 25
    }
  }

  test("should spool an open stream before running another query") {
    withSpillingEngine { (engine, dir) =>
      val expected = engine.query(query).rows
      val cursor   = engine.openQuery(query, stream = true)
      val head     = cursor.take(10).toIndexedSeq
      spillFolders(dir) shouldBe Nil
      engine.query("from 'spec/tpch/data/nation.parquet'").rowCount shouldBe 25
      spillFolders(dir).size shouldBe 1
      (head ++ cursor.toIndexedSeq) shouldBe expected
      cursor.close()
      spillFolders(dir) shouldBe Nil
    }
  }

  test("should fail the next read after a cancel between reads") {
    Using.resource(WvletEmbed.open()) { engine =>
      val cursor = engine.openQuery(endless, stream = true)
      cursor.next().size shouldBe 32
      cursor.cancel()
      val e = intercept[WvletLangException](cursor.next())
      e.statusCode shouldBe StatusCode.QUERY_CANCELLED
      engine.query("from 'spec/tpch/data/nation.parquet'").rowCount shouldBe 25
    }
  }

  test("should raise a failure of the streamed query and keep the engine usable") {
    Using.resource(WvletEmbed.open()) { engine =>
      // Fails in the first batch or a later one, depending on the parts in flight
      intercept[WvletLangException] {
        Using.resource(
          engine.openQuery(
            s"select case when l_orderkey > 50000 then cast(l_comment as integer) else 1 end as x from '${lineitem}'",
            QueryLanguage.Sql,
            stream = true
          )
        )(_.foreach(_ => ()))
      }
      engine.query("from 'spec/tpch/data/nation.parquet'").rowCount shouldBe 25
    }
  }

  test("should close an open stream with the engine") {
    val engine = WvletEmbed.open()
    val cursor = engine.openQuery(endless, stream = true)
    cursor.next()
    engine.close()
    cursor.isClosed shouldBe true
    intercept[WvletLangException](cursor.next())
  }

  test("should read a tested query in memory") {
    Using.resource(WvletEmbed.open()) { engine =>
      Using.resource(
        engine.openQuery(
          "from 'spec/tpch/data/nation.parquet'\ntest _.size should be 25",
          stream = true
        )
      ) { cursor =>
        cursor.size shouldBe 25
      }
    }
  }

end WvletEmbedStreamTest
