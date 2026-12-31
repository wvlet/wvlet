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
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.lang.embedded.WvletEmbed
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.engine.catalog.lstore.LogProtocol
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.test.UniTest

/** L-Store databases on object stores, attached by URI, over in-memory stores */
class LogObjectStoreDatabaseTest extends UniTest:
  private val s3 = MemoryObjectStore()
  private val gs = MemoryObjectStore()
  LogDatabases.setStore("s3://wvlet-test", s3)
  LogDatabases.setStore("gs://wvlet-test", gs)

  private def newPrefix(): String =
    s"dbs/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"

  private def withEmbed[A](body: WvletEmbed => A): A =
    val e = WvletEmbed.open(".")
    try body(e)
    finally e.close()

  // The data file paths an export's export.json lists
  private def exportedFiles(json: String): Seq[String] =
    wvlet.uni.json.JSON.parse(json) match
      case wvlet.uni.json.JSON.JSONObject(fields) =>
        fields
          .collectFirst { case ("files", wvlet.uni.json.JSON.JSONArray(xs)) =>
            xs.collect { case wvlet.uni.json.JSON.JSONString(f) =>
              f
            }
          }
          .getOrElse(Nil)
      case _ =>
        Nil

  private def ids(e: WvletEmbed, q: String): Seq[Any] = e.query(q).rows.map(_.head)

  test("create, write, read, and reopen a database on S3") {
    val db     = s"s3://wvlet-test/${newPrefix()}"
    val before = s3.keys.toSet
    withEmbed { e =>
      e.query(s"create database '${db}' as prod")
      e.query("from [[3, 'c']] as t(id, name)\nsave to prod.main.events")
      e.query("from [[1, 'a']] as t(id, name)\nappend to prod.main.events")
      e.query("from [[2, 'b']] as t(id, name)\nappend to prod.main.events")
      ids(e, "from prod.main.events\nselect id\norder by id") shouldBe Seq(1L, 2L, 3L)
      ids(e, "from prod.main.events at version 2\nselect id\norder by id") shouldBe Seq(1L, 3L)
      e.query("from prod.main.events\nwhere id = 2\ndelete")
      ids(e, "from prod.main.events\nselect id\norder by id") shouldBe Seq(1L, 3L)
    }
    // Everything is under the database's prefix
    (s3.keys.toSet -- before).filterNot(_.startsWith(s"${db}/")) shouldBe Set.empty
    val keys = s3.keys.filter(_.startsWith(s"${db}/"))
    keys shouldContain s"${db}/${LogProtocol.path(1)}"
    keys.exists(_.startsWith(s"${db}/log/")) shouldBe true
    keys.exists(k => k.startsWith(s"${db}/data/") && k.endsWith(".parquet")) shouldBe true
    withEmbed { e =>
      e.query(s"import database '${db}/' as prod")
      ids(e, "from prod.main.events\nselect id\norder by id") shouldBe Seq(1L, 3L)
    }
  }

  test("export Iceberg tables on S3 and refresh them without listing") {
    val db                         = s"s3://wvlet-test/${newPrefix()}"
    def text(path: String): String = String(s3.get(ObjectUri.parse(s"${db}/${path}")), "UTF-8")
    def metadata(): String         =
      val n = text("iceberg/events/metadata/version-hint.text").trim
      text(s"iceberg/events/metadata/v${n}.metadata.json")
    withEmbed { e =>
      e.query(s"create database '${db}' as prod")
      e.query("from [[1, 'a']] as t(id, name)\nsave to prod.main.events")
      val exported = e.query("call prod.export_iceberg('events')\nselect status, content").rows
      exported.head.head shouldBe "ok"
      exported.head(1).toString shouldContain s"\"path\":\"${db}/iceberg/events\""
      metadata() shouldContain s"\"location\":\"${db}/iceberg/events\""
      // Writes and blocks refresh the export by its index, with no listing
      s3.resetRequests()
      e.query("from [[2, 'b']] as t(id, name)\nappend to prod.main.events")
      e.query("transaction {\n  from [[3, 'c']] as t(id, name)\n  append to prod.main.events\n}")
      s3.requests.getOrElse("list", 0L) shouldBe 0L
      metadata() shouldContain "\"wvlet.lstore.version\":\"3\""
      text("iceberg/events/export.json") shouldContain s"\"version\":3"
      // The manifest names the data files by their S3 URIs
      val files = exportedFiles(text("iceberg/events/export.json"))
      files.size shouldBe 3
      val n        = text("iceberg/events/metadata/version-hint.text").trim
      val manifest = String(
        s3.get(ObjectUri.parse(s"${db}/iceberg/events/metadata/${n}-m0.avro")),
        "ISO-8859-1"
      )
      files.foreach(f => manifest shouldContain s"${db}/${f}")
      // Expiry keeps the exported files; a dropped export releases them
      e.query("from [[9, 'z']] as t(id, name)\nsave to prod.main.events")
      e.query("call prod.drop_iceberg_export('events')")
      e.query("call prod.export_iceberg('events', version: 3)")
      e.query("call prod.set_retention(days: 0, versions: 1)")
      e.query("call prod.expire()\nselect status").rows shouldBe Seq(Seq("ok"))
      files.foreach(f => s3.keys shouldContain s"${db}/${f}")
      s3.resetRequests()
      e.query("call prod.drop_iceberg_export('events')")
      s3.requests.getOrElse("list", 0L) shouldBe 0L
      // Only claims of replaced exports are left, for garbage collection
      s3.keys
        .filter(_.startsWith(s"${db}/iceberg/events/metadata/"))
        .forall(_.endsWith("-m0.avro")) shouldBe true
      s3.keys.exists(_.startsWith(s"${db}/iceberg/events/export.json")) shouldBe false
    }
  }

  test("rewrite files, check, and expire a database on GCS") {
    val db = s"gs://wvlet-test/${newPrefix()}"
    withEmbed { e =>
      e.query(s"create database '${db}' as g if not exists")
      for i <- 1 to 3 do
        e.query(s"from [[${i}]] as t(id)\nappend to g.main.t")
      val rewrite = e.query("call g.rewrite_files('t')\nselect status, content").rows.head
      rewrite.head shouldBe "ok"
      rewrite(1).toString shouldContain "\"files_after\":1"
      ids(e, "from g.main.t\nselect id\norder by id") shouldBe Seq(1L, 2L, 3L)
      e.query("call g.check()\nselect status").rows shouldBe Seq(Seq("ok"))
      e.query("call g.expire()\nselect status").rows shouldBe Seq(Seq("ok"))
      ids(e, "from g.main.t\nselect id\norder by id") shouldBe Seq(1L, 2L, 3L)
    }
  }

  test("report a damaged data file on an object store") {
    val db = s"s3://wvlet-test/${newPrefix()}"
    withEmbed { e =>
      e.query(s"create database '${db}' as prod")
      e.query("from [[1]] as t(id)\nsave to prod.main.t")
      val file = s3.keys.find(k => k.startsWith(s"${db}/data/")).get
      s3.put(wvlet.uni.cloud.storage.ObjectUri.parse(file), Array[Byte](1, 2, 3))
      e.query("call prod.check()\nselect status").rows shouldBe Seq(Seq("failed"))
      intercept[WvletLangException](e.query("from prod.main.t")).statusCode shouldBe
        StatusCode.CORRUPTED_DATA_FILE
    }
  }

  test("reject credentials and unknown options, and options on a local folder") {
    withEmbed { e =>
      val db = s"s3://wvlet-test/${newPrefix()}"
      intercept[WvletLangException](
        e.query(s"create database '${db}' as prod with access_key: 'AKIA'")
      ).getMessage shouldContain "never from the query"
      intercept[WvletLangException](
        e.query(s"create database '${db}' as prod with endpoint: 'ftp://x'")
      ).getMessage shouldContain "http(s) URL"
      intercept[WvletLangException](
        e.query(s"create database '${db}' as prod with region: 'x.example.com/'")
      ).getMessage shouldContain "region name"
      intercept[WvletLangException](
        e.query(s"create database 'target/obj-${newPrefix()}' as loc with profile: 'p'")
      ).getMessage shouldContain "no store options"
      intercept[WvletLangException](e.query(s"create database 'ftp://host/db' as f"))
        .statusCode shouldBe StatusCode.NOT_IMPLEMENTED
    }
  }

  test("refuse a database outside a server's allowed prefixes") {
    val before = RemoteAccess.policy
    RemoteAccess.setProcessPolicy(RemoteAccessPolicy.allowPrefixes(Seq("s3://wvlet-test/allowed/")))
    try withEmbed { e =>
        intercept[WvletLangException](
          e.query(s"create database 's3://wvlet-test/${newPrefix()}' as prod")
        ).statusCode shouldBe StatusCode.PERMISSION_DENIED
        intercept[WvletLangException](
          e.query(
            s"create database 's3://wvlet-test/allowed/${newPrefix()}' as p " +
              "with endpoint: 'https://example.com'"
          )
        ).getMessage shouldContain "not accepted from a query"
        e.query(s"create database 's3://wvlet-test/allowed/${newPrefix()}' as ok")
        e.query("from [[1]] as t(id)\nsave to ok.main.t")
        ids(e, "from ok.main.t\nselect id") shouldBe Seq(1L)
      }
    finally RemoteAccess.setProcessPolicy(before)
  }

end LogObjectStoreDatabaseTest
