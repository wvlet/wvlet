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
package wvlet.lang.engine

import wvlet.lang.model.RelationType
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.nio.file.Files

/** Compiling must not read a pipe, whose rows only the query can read */
class CsvPipeTest extends UniTest:

  private val folder = Files.createTempDirectory("wvlet-csv-pipe")

  override def afterAll: Unit = FileSystem.deleteRecursively(IOPath.parse(folder.toString))

  test("leave a pipe and links to it untyped") {
    val dir  = Files.createDirectory(folder.resolve("pipe"))
    val pipe = dir.resolve("p.csv")
    // No process writes to the pipe: a scan of it would wait forever
    if scala.sys.process.Process(Seq("mkfifo", pipe.toString)).! != 0 then
      skip("mkfifo is not available")
    val absolute = Files.createSymbolicLink(dir.resolve("a.csv"), pipe)
    val relative = Files.createSymbolicLink(
      dir.resolve("r.csv"),
      dir.getFileSystem.getPath("a.csv")
    )
    for p <- Seq(pipe, absolute, relative) do
      @volatile
      var schema: Option[Option[RelationType]] = None
      val reader                               =
        new Thread:
          override def run(): Unit = schema = Some(WvletEngine().fileSchema(p.toString))
      reader.setDaemon(true)
      reader.start()
      reader.join(20000)
      if reader.isAlive then
        fail(s"Typing ${p} waits for the pipe")
      schema shouldBe Some(None)
  }

  test("type a link to a file") {
    val dir  = Files.createDirectory(folder.resolve("link"))
    val file = Files.writeString(dir.resolve("c.csv"), "n\n1\n")
    val link = Files.createSymbolicLink(dir.resolve("l.csv"), file.getFileName)
    WvletEngine().fileSchema(link.toString).get.fields.map(_.name.name) shouldBe Seq("n")
  }

end CsvPipeTest
