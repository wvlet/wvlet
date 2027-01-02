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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

/** `wvlet store changes <db> <table> --from <v>`: a table's row changes as JSON lines */
class WvletChangesCommandTest extends UniTest:
  private def output(args: String*): String = captureStdout(WvletMain.main(args.toArray))

  private val db = s"target/cli-changes/${System.nanoTime()}"

  WvletMain.main(
    Array(
      "run",
      s"create database '${db}' as d\nfrom [[1, 'a'], [2, 'b']] as t(id, v)\n" +
        "save to d.main.orders\nfrom [[3, 'c']] as t(id, v)\nappend to d.main.orders\n" +
        "from [[4]] as t(id)\nsave to d.main.`order`"
    )
  )

  test("should write each changed row with its change columns as a JSON line") {
    val lines = output("store", "changes", db, "orders", "--from", "0").trim.split("\n").toSeq
    lines.size shouldBe 3
    lines.head shouldContain "\"id\":1"
    lines.head shouldContain "\"_change\":\"insert\""
    lines.head shouldContain "\"_version\":1"
    lines.last shouldContain "\"id\":3"
    lines.last shouldContain "\"_version\":2"
  }

  test("should write Debezium envelopes with --format debezium") {
    val lines =
      output("store", "changes", db, "orders", "--from", "1", "--format", "debezium")
        .trim
        .split("\n")
        .toSeq
    lines.size shouldBe 1
    lines.head shouldContain "\"before\":null"
    lines.head shouldContain "\"after\":{\"id\":3,\"v\":\"c\"}"
    lines.head shouldContain "\"op\":\"c\""
    lines.head shouldContain "\"table\":\"orders\""
    lines.head shouldContain "\"version\":2"
    intercept[WvletLangException](
      WvletMain.main(Array("store", "changes", db, "orders", "--from", "1", "--format", "avro"))
    ).statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  test("should stop at --to and print nothing for an empty range") {
    output("store", "changes", db, "orders", "--from", "0", "--to", "1")
      .trim
      .split("\n")
      .size shouldBe 2
    output("store", "changes", db, "orders", "--from", "2").trim shouldBe ""
  }

  test("should read a table whose name is a keyword") {
    output("store", "changes", db, "order", "--from", "0").trim shouldContain "\"id\":4"
  }

  test("should need --from and a plain table name") {
    intercept[WvletLangException](WvletMain.main(Array("store", "changes", db, "orders")))
      .statusCode shouldBe StatusCode.INVALID_ARGUMENT
    intercept[WvletLangException](
      WvletMain.main(Array("store", "changes", db, "orders`; drop", "--from", "0"))
    ).statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  test("should read after a subscription's version and advance it past what it wrote") {
    val sub = s"target/cli-changes/sub-${System.nanoTime()}"
    WvletMain.main(
      Array(
        "run",
        s"create database '${sub}' as s\nuse s\nfrom [[1], [2]] as t(id)\nsave to orders\n" +
          "from [[1]] as t(id)\nsave to other\ncreate subscription etl on orders\n" +
          "create subscription both on orders, other"
      )
    )
    output("store", "changes", sub, "orders", "--subscription", "etl").trim shouldBe ""
    WvletMain.main(
      Array("run", s"import database '${sub}' as s\nfrom [[3]] as t(id)\nappend to s.orders")
    )
    val lines =
      output("store", "changes", sub, "orders", "--subscription", "etl").trim.split("\n").toSeq
    lines.size shouldBe 1
    lines.head shouldContain "\"id\":3"
    // The cursor moved past the version it wrote
    output("store", "changes", sub, "orders", "--subscription", "etl").trim shouldBe ""
    // Advancing a subscription of two tables after reading one would skip the other's changes
    intercept[WvletLangException](
      WvletMain.main(Array("store", "changes", sub, "orders", "--subscription", "both"))
    ).statusCode shouldBe StatusCode.INVALID_ARGUMENT
    intercept[WvletLangException](
      WvletMain.main(
        Array("store", "changes", sub, "orders", "--subscription", "etl", "--from", "1")
      )
    ).statusCode shouldBe StatusCode.INVALID_ARGUMENT
    intercept[WvletLangException](
      WvletMain.main(Array("store", "changes", sub, "orders", "--from", "1", "--follow"))
    ).statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  test("should keep a subscription where it was when standard output takes no more") {
    val sub = s"target/cli-changes/closed-${System.nanoTime()}"
    WvletMain.main(
      Array(
        "run",
        s"create database '${sub}' as s\nuse s\nfrom [[1]] as t(id)\nsave to orders\n" +
          "create subscription etl on orders\nfrom [[2]] as t(id)\nappend to orders"
      )
    )
    val closed =
      new java.io.OutputStream:
        override def write(b: Int): Unit = throw java.io.IOException("Broken pipe")
    intercept[WvletLangException](
      Console.withOut(closed)(
        // Unlike with an array, a failed task doesn't end the process
        WvletMain.main(s"store changes ${sub} orders --subscription etl")
      )
    ).statusCode shouldBe StatusCode.TASK_FAILED
    output("store", "changes", sub, "orders", "--subscription", "etl") shouldContain "\"id\":2"
  }

  test("should post each transaction to a webhook and advance only after it answered") {
    import com.sun.net.httpserver.HttpServer
    import java.net.InetSocketAddress
    val sub    = s"target/cli-changes/hook-${System.nanoTime()}"
    val bodies = java.util.concurrent.ConcurrentLinkedQueue[String]()
    @volatile
    var status = 200
    val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext(
      "/hook",
      ex =>
        val body = String(ex.getRequestBody.readAllBytes(), "UTF-8")
        if status == 200 then
          bodies.add(body)
        ex.sendResponseHeaders(status, -1)
        ex.close()
    )
    server.start()
    try
      val hook = s"http://127.0.0.1:${server.getAddress.getPort}/hook"
      WvletMain.main(
        Array(
          "run",
          s"create database '${sub}' as s\nuse s\nfrom [[1]] as t(id)\nsave to orders\n" +
            "create subscription etl on orders\nfrom [[2]] as t(id)\nappend to orders\n" +
            "from [[3], [4]] as t(id)\nappend to orders"
        )
      )
      // A refused post fails the command and leaves the subscription
      status = 400
      intercept[WvletLangException](
        WvletMain.main(
          Array("store", "changes", sub, "orders", "--subscription", "etl", "--sink", hook)
        )
      )
      bodies.isEmpty shouldBe true
      // Messages name the status and the host, but not the parts that may hold a secret
      val at                              = s"127.0.0.1:${server.getAddress.getPort}"
      def messageOf(sink: String): String =
        intercept[WvletLangException](
          WvletMain.main(
            Array("store", "changes", sub, "orders", "--subscription", "etl", "--sink", sink)
          )
        ).getMessage
      status = 503
      val refused = messageOf(s"http://user:pw@${at}/hook?key=secret")
      refused shouldContain s"http://${at} failed with status 503"
      Seq("pw", "secret", "/hook").foreach(refused shouldNotContain _)
      status = 200
      output("store", "changes", sub, "orders", "--subscription", "etl", "--sink", hook)
        .trim shouldBe ""
      val posts = bodies.toArray.toSeq.map(_.toString)
      posts.size shouldBe 2
      posts(0) shouldContain "\"id\":2"
      posts(1).trim.split("\n").size shouldBe 2
      // The subscription moved past what the webhook holds
      output("store", "changes", sub, "orders", "--subscription", "etl", "--sink", hook)
      bodies.size shouldBe 2
    finally
      server.stop(0)
    end try
  }

  test("should refuse a sink URI it can't send to") {
    intercept[WvletLangException](
      WvletMain.main(
        Array("store", "changes", db, "orders", "--from", "0", "--sink", "s3://bucket/x")
      )
    ).statusCode shouldBe StatusCode.NOT_IMPLEMENTED
    intercept[WvletLangException](
      WvletMain.main(Array("store", "changes", db, "orders", "--from", "0", "--sink", "localhost"))
    ).statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

end WvletChangesCommandTest
