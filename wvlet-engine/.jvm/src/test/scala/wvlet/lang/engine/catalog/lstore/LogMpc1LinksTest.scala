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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path

/** Files outside a database that are reached through symbolic links */
class LogMpc1LinksTest extends UniTest:
  private val schema = Schema(IndexedSeq(Field("id", PType.Int64)))

  private val dir: Path = Files.createTempDirectory("lstore-links").toRealPath()

  private def write(path: String, id: Long): String = Mpc1TestFiles.write(
    s"${dir}/${path}",
    schema.names,
    Seq(Seq(id))
  )

  private def link(name: String, to: String): String =
    Files.createSymbolicLink(dir.resolve(name), dir.resolve(to)).toString

  private def newWarehouse(name: String): LogWarehouse =
    val root = s"${dir}/${name}"
    val w    = new LogWarehouse(root, LogWarehouse.create(root))
    w.replace("t", schema, Nil)
    w.refresh()
    w

  test("refuse files of the database's folder that a link names") {
    val w    = newWarehouse("db1")
    val file = write("db1/data/in/a.mpc1", 1)
    Files.createDirectories(dir.resolve("out1"))
    val folder = link("db1-link", "db1")
    val single = link("out1/b.mpc1", "db1/data/in/a.mpc1")
    Seq(
      file,
      s"${folder}/data/in/a.mpc1",
      s"${folder}/data/in/",
      s"${folder}/data/in/*.mpc1",
      single,
      s"${dir}/out1"
    ).foreach { p =>
      intercept[WvletLangException](w.addFiles("t", p)).getMessage shouldContain
        "in the folder of the database"
    }
    // Also when the database was opened through the link
    val linked = new LogWarehouse(folder, LogWarehouse.open(folder))
    intercept[WvletLangException](linked.addFiles("t", file)).getMessage shouldContain
      "in the folder of the database"
  }

  test("add a file once, whatever path names it") {
    val w      = newWarehouse("db2")
    val file   = write("in2/a.mpc1", 1)
    val folder = link("in2-link", "in2")
    val single = link("a2.mpc1", "in2/a.mpc1")
    w.addFiles("t", s"${folder}/a.mpc1").files shouldBe 1
    Seq(file, single, folder, s"${folder}/*.mpc1").foreach { p =>
      val again = w.addFiles("t", p)
      (again.files, again.skipped) shouldBe (0, 1)
    }
    w.removeFiles("t", single).files shouldBe 1
    w.addFiles("t", file, addAgain = true).files shouldBe 1
    // Gone, and named through the link
    Files.delete(Path.of(file))
    w.removeFiles("t", s"${folder}/a.mpc1").files shouldBe 1
  }

end LogMpc1LinksTest
