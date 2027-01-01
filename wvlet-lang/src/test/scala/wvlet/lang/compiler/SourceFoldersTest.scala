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
package wvlet.lang.compiler

import wvlet.uni.io.IO
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

class SourceFoldersTest extends UniTest:
  test("should list the files that an uncached scan lists") {
    val names   = (f: Seq[VirtualFile]) => f.map(_.path).sorted
    val folders = SourceFolders()
    for
      path <- List("spec/basic", "spec/tpcds", "wvlet-stdlib/module", "spec", "spec/basic/hello.wv")
      _    <- 0 until 2
    do
      names(folders.listSourceFiles(path)) shouldBe names(SourceIO.listSourceFiles(path))
  }

  private def folderOf(files: String*): String =
    val dir = IO.createTempDirectory(prefix = "source-folders-test")
    files.foreach { f =>
      val path = IOPath.parse(s"${dir.path}/${f}")
      path.parent.foreach(IO.createDirectoryIfNotExists)
      IO.writeString(path, "")
    }
    dir.path

  private def workFiles(dir: String): List[String] =
    SourceFolders().listWorkFolder(dir).map(_.path.stripPrefix(s"${dir}/")).toList.sorted

  test("should list the nested folders of a project, other than those of tools") {
    val files = List("models/marts/m.wv", "models/staging/web/s.wv", "models/staging/web/t.sql")
    val dir   = folderOf(
      files ++
        List(
          "node_modules/pkg/n.wv",
          ".git/g.wv",
          "target/t.wv",
          "models/spec/s.wv",
          "sub/wvlet.json",
          "sub/x.wv",
          "wvlet.json"
        )*
    )
    workFiles(dir) shouldBe files
    SourceIO.listSourceFilesRecursively(dir).size shouldBe files.size
    WorkEnv(dir).targetFolder shouldBe s"${dir}/target"
  }

  test("should stop at a depth that only a cycle of links reaches") {
    def nested(depth: Int) = s"${"d/" * depth}a.wv"
    val dir                = folderOf(nested(31), nested(32))
    SourceIO.listSourceFilesRecursively(dir).map(_.path) shouldBe Seq(s"${dir}/${nested(31)}")
  }

  test("should not search a folder without wvlet.json, other than its models") {
    val nested = folderOf("data/deep/a.wv", "models/staging/s.wv")
    workFiles(nested) shouldBe Nil
    WorkEnv(nested).targetFolder shouldNotBe s"${nested}/target"

    val dbt = folderOf("dbt_project.yml", "models/orders.sql")
    workFiles(dbt) shouldBe Nil
    WorkEnv(dbt).targetFolder shouldNotBe s"${dbt}/target"

    val withModels = folderOf("data/deep/a.wv", "models/n.wv", "models/staging/s.wv")
    workFiles(withModels) shouldBe List("models/n.wv", "models/staging/s.wv")
    WorkEnv(withModels).targetFolder shouldBe s"${withModels}/target"
  }

  test("should list a file of the catalog folder once") {
    // The scans of a relative root and of its catalog folder must spell a path in the same way
    val name = s"target/source-folders-test-${System.nanoTime()}"
    IO.createDirectoryIfNotExists(IOPath.parse(s"${name}/catalog/db"))
    List("m.wv", "catalog/db/main.wv", "wvlet.json").foreach(f =>
      IO.writeString(IOPath.parse(s"${name}/${f}"), "")
    )
    for root <- List(name, s"./${name}", s"${name}/.") do
      val units = CompilationUnitCache().unitsIn(List(root))(_ => ())
      units.map(_.sourceFile.fileName).sorted shouldBe List("main.wv", "m.wv").sorted
  }

end SourceFoldersTest
