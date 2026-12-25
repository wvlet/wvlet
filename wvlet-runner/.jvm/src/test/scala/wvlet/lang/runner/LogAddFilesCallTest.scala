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

import wvlet.lang.api.WvletLangException
import wvlet.lang.embedded.WvletEmbed
import wvlet.uni.cloud.plazma.MPC1
import wvlet.uni.cloud.plazma.MPC1WriteOptions
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.msgpack.spi.Value.LongValue
import wvlet.uni.msgpack.spi.Value.StringValue
import wvlet.uni.test.UniTest

/** `call add_files(...)` and `call remove_files(...)`: MPC1 files that an L-Store table reads */
class LogAddFilesCallTest extends UniTest:
  private def withEvents[A](create: String)(body: (WvletEmbed, String) => A): A =
    val e   = WvletEmbed.open(".")
    val n   = s"${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
    val dir = s"target/engine-mpc1/${n}"
    try
      FileSystem.createDirectoryIfNotExists(IOPath.parse(dir))
      Seq(2L -> "b", 3L -> "c").foreach { (id, name) =>
        val w = MPC1.newWriter(MPC1WriteOptions.default)
        w.addRow("id" -> LongValue(id), "name" -> StringValue(name))
        FileSystem.writeBytes(s"${dir}/${name}.mpc1", w.toByteArray)
      }
      e.query(s"create database 'target/engine-warehouse/${n}' as prod")
      e.query(create)
      body(e, dir)
    finally
      e.close()

  private val save =
    "from [[1, 'a']] as t(id, name)\nselect id::long as id, name\n" + "save to prod.main.events"

  private def call(e: WvletEmbed, q: String): String =
    val rows = e.query(s"${q}\nselect connector, tool, status, content").rows
    rows.size shouldBe 1
    rows.head.take(3).last shouldBe "ok"
    rows.head(3).toString

  test("add files by a relative path, query them with Parquet rows, and take them out") {
    withEvents(save) { (e, dir) =>
      val added = call(e, s"call prod.add_files('events', files: '${dir}/*.mpc1')")
      added shouldContain "\"files_added\":2"
      added shouldContain "\"rows_added\":2"
      e.query("from prod.main.events\norder by id").rows shouldBe
        Seq(Seq(1L, "a"), Seq(2L, "b"), Seq(3L, "c"))
      e.query("from prod.main.events\nwhere name = 'c'\nselect id").rows shouldBe Seq(Seq(3L))
      e.query("from prod.main.events\ngroup by name\nagg id.sum as s\norder by name")
        .rows
        .size shouldBe 3
      e.query("from prod.main.events\nagg _.count").rows shouldBe Seq(Seq(3L))
      e.query("from changes(prod.main.events, from: 1)\nselect id, _change\norder by id")
        .rows shouldBe Seq(Seq(2L, "insert"), Seq(3L, "insert"))
      e.query("from prod.main.events\nwhere id = 2\ndelete")
      e.query("from prod.main.events\nselect id\norder by id").rows shouldBe Seq(Seq(1L), Seq(3L))
      call(e, s"call prod.remove_files('events', files: '${dir}/c.mpc1')") shouldContain
        "\"rows_removed\":1"
      e.query("from prod.main.events\nselect id").rows shouldBe Seq(Seq(1L))
    }
  }

  test("reject bad arguments, a declared key, a NULL in a NOT NULL column, and a transaction") {
    withEvents(save) { (e, dir) =>
      def error(q: String) = intercept[WvletLangException](e.query(q)).getMessage
      error("call prod.add_files('events')") shouldContain "needs files"
      error(s"call prod.add_files('events', files: '${dir}', add_again: 1)") shouldContain
        "true or false"
      error(s"call prod.add_files('events', files: '${dir}', format: 'x')") shouldContain
        "has no argument format"
      error(s"transaction {\n  call prod.add_files('events', files: '${dir}')\n}") shouldContain
        "transaction block"
      e.query(
        "table keyed in prod.main = {\n  id: long primary key\n  name: string\n}\n" +
          "create table prod.main.keyed"
      )
      error(s"call prod.add_files('keyed', files: '${dir}')") shouldContain "unique key"
      e.query(
        "table strict in prod.main = {\n  id: long\n  name: string\n  k: long not null\n}\n" +
          "create table prod.main.strict"
      )
      error(s"call prod.add_files('strict', files: '${dir}')") shouldContain "NOT NULL"
    }
  }

end LogAddFilesCallTest
