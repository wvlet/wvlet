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
package wvlet.lang.cli

import wvlet.lang.api.WvletLangException
import wvlet.lang.server.WvletServer
import wvlet.lang.test.WvletDITest
import wvlet.uni.http.HttpServer

import java.io.ByteArrayOutputStream

/** `wvlet run -t wvlet --host ...` reads results over the server's native query protocol */
class WvletRemoteRunTest extends WvletDITest:

  initDesign:
    _.add(WvletServer.testDesign)

  private def run(args: String*): String =
    val out = ByteArrayOutputStream()
    Console.withOut(out) {
      WvletMain.main(
        (
          Seq(
            "run",
            "-t",
            "wvlet",
            "--host",
            "localhost",
            "--port",
            dep[HttpServer].localPort.toString
          ) ++ args
        ).toArray
      )
    }
    out.toString("UTF-8")

  test("should show a remote result in a box") {
    val out = run("from [[1, 'a'], [2, 'b']] as t(id, name)")
    out shouldContain "id"
    out shouldContain "a"
    out shouldContain "2 rows"
  }

  test("should write every row of a large remote result as CSV") {
    val out = run(
      "--format",
      "csv",
      "from unnest(range(0, 300)) as a(x) cross join unnest(range(0, 100)) as b(y) " +
        "select x * 100 + y as i order by i"
    )
    val lines = out.linesIterator.toIndexedSeq
    lines.head shouldBe "i"
    lines.tail.map(_.toLong) shouldBe (0L until 30000L)
  }

  test("should fail on a remote query error") {
    val e = intercept[WvletLangException](run("from table_that_does_not_exist"))
    e.getMessage shouldContain "table_that_does_not_exist"
  }

end WvletRemoteRunTest
