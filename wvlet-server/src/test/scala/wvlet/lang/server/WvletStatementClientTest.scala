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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.runner.connector.WvletStatementClient
import wvlet.lang.test.WvletDITest
import wvlet.uni.http.HttpServer

/** [[WvletStatementClient]] against a live server: the native query protocol end to end */
class WvletStatementClientTest extends WvletDITest:

  initDesign:
    _.add(WvletServer.testDesign)

  private def withClient[U](body: WvletStatementClient => U): U =
    val client = WvletStatementClient(s"http://localhost:${dep[HttpServer].localPort}")
    try body(client)
    finally client.close()

  test("should read a small result from the submit's answer") {
    withClient { client =>
      val r = client.execute("from [[1, 'a'], [2, 'b']] as t(id, name)")
      try
        r.columns.map(c => (c.name, c.typeName)) shouldBe
          IndexedSeq("id" -> "int", "name" -> "string")
        r.rows.toList shouldBe List(IndexedSeq(1L, "a"), IndexedSeq(2L, "b"))
        r.rowCount shouldBe Some(2L)
      finally
        r.close()
    }
  }

  test("should read a result of many batches in order") {
    withClient { client =>
      val r = client.execute(
        // 600,000 rows in order: three batches of about 4 MB
        "from unnest(range(0, 1000)) as a(x) cross join unnest(range(0, 600)) as b(y) " +
          "select x * 600 + y as i, (x * 600 + y) * 2 as j order by i"
      )
      try
        var n = 0L
        r.rows
          .foreach { row =>
            if row(0) != n || row(1) != n * 2 then
              fail(s"Row ${n} was ${row}")
            n += 1
          }
        n shouldBe 600000L
        r.rowCount shouldBe Some(600000L)
      finally
        r.close()
    }
  }

  test("should run SQL and keep the session across queries") {
    withClient { client =>
      client.execute("from [[1], [2], [3]] as t(n) save to native_nums").close()
      val r = client.execute("select count(*) as cnt from native_nums", language = Some("sql"))
      try r.rows.toList shouldBe List(IndexedSeq(3L))
      finally r.close()
    }
  }

  test("should report a failed query as an exception with its status code") {
    withClient { client =>
      val e = intercept[WvletLangException](client.execute("from table_that_does_not_exist"))
      e.statusCode shouldBe StatusCode.TABLE_NOT_FOUND
      e.getMessage shouldContain "table_that_does_not_exist"
    }
  }

end WvletStatementClientTest
