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

import wvlet.lang.compiler.codegen.GenSQL
import wvlet.uni.io.IOPath

import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.nio.file.attribute.FileTime

class SourceIOTest extends TestFolders:
  private def newFolder(): Path =
    Files.createDirectories(Path.of("target"))
    val dir = Files.createTempDirectory(Path.of("target"), "source-io-test")
    deleteAfterAll(IOPath.parse(dir.toString))
    dir

  test("should read the last-modified time of a file, and 0 for a missing one") {
    val dir  = newFolder()
    val file = dir.resolve("a.wv")
    SourceIO.lastUpdatedAt(file.toString) shouldBe 0L
    Files.writeString(file, "select 1")
    Files.setLastModifiedTime(file, FileTime.fromMillis(1_700_000_000_000L))
    SourceIO.lastUpdatedAt(file.toString) shouldBe 1_700_000_000_000L
  }

  test("should see an edit of a linked file, and a link to another file") {
    val dir              = newFolder()
    val file             = Files.writeString(dir.resolve("a.wv"), "select 1")
    val link             = Files.createSymbolicLink(dir.resolve("link.wv"), file.toAbsolutePath)
    val linkedAt         = Files.getLastModifiedTime(link, LinkOption.NOFOLLOW_LINKS).toMillis
    def setTime(t: Long) = Files.setLastModifiedTime(file, FileTime.fromMillis(t))
    setTime(linkedAt - 60000L)
    SourceIO.lastUpdatedAt(link.toString) shouldBe linkedAt
    setTime(linkedAt + 60000L)
    SourceIO.lastUpdatedAt(link.toString) shouldBe linkedAt + 60000L
    Files.delete(file)
    SourceIO.lastUpdatedAt(link.toString) shouldBe 0L
  }

  test("should list source files in natural order, numbers compared as numbers") {
    val dir = newFolder()
    List("q10.wv", "q2.wv", "q1.wv", "notes.txt").foreach(f =>
      Files.writeString(dir.resolve(f), "select 1")
    )
    CompilationUnit.fromPath(dir.toString).map(_.sourceFile.fileName) shouldBe
      List("q1.wv", "q2.wv", "q10.wv")
  }

  test("should read a query file by its path in the work folder") {
    val dir = newFolder()
    // Subfolders are read if the folder itself has a source file
    Files.writeString(dir.resolve("top.wv"), "select 1")
    for (folder, i) <- List("a", "b").zipWithIndex do
      Files.createDirectories(dir.resolve(folder))
      Files.writeString(dir.resolve(s"${folder}/daily.wv"), s"from [[${i}]] as t(id)")
    for path <- List(dir, dir.toAbsolutePath) do
      val compiler = Compiler(
        CompilerOptions(sourceFolders = List(path.toString), workEnv = WorkEnv(path.toString))
      )
      for (folder, i) <- List("a", "b").zipWithIndex do
        val unit   = CompilationUnit.fromWvletString(s"from '${folder}/daily.wv'")
        val result = compiler.compileSingleUnit(unit)
        GenSQL.generateSQL(unit)(using result.context) shouldContain s"(${i})"
  }

  test("should recompile a source file edited after the last compile") {
    val dir  = newFolder()
    val file = dir.resolve("m.wv")
    Files.writeString(file, "model m = { select 1 as a }")
    Files.setLastModifiedTime(file, FileTime.fromMillis(1_700_000_000_000L))
    val compiler = Compiler(
      CompilerOptions(sourceFolders = List(dir.toString), workEnv = WorkEnv(dir.toString))
    )
    def sqlOfM: String =
      val unit = CompilationUnit.fromWvletString("from m")
      try
        val result = compiler.compileSingleUnit(unit)
        GenSQL.generateSQL(unit)(using result.context)
      finally
        compiler.releaseUnit(unit)

    sqlOfM shouldContain "1 as a"
    Files.writeString(file, "model m = { select 1 as b }")
    Files.setLastModifiedTime(file, FileTime.fromMillis(System.currentTimeMillis() + 60_000L))
    sqlOfM shouldContain "1 as b"
  }

  private val longAgo = FileTime.fromMillis(1_700_000_000_000L)

  /** Date the folders back, as if their last change was not a moment ago */
  private def settle(folders: Path*): Unit = folders.foreach(Files.setLastModifiedTime(_, longAgo))

  private def compilerOf(dir: Path): Compiler = Compiler(
    CompilerOptions(sourceFolders = List(dir.toString), workEnv = WorkEnv(dir.toString))
  )

  private def namesOf(c: Compiler): List[String] = c
    .localCompilationUnits
    .map(_.sourceFile.fileName)

  private def sqlOf(c: Compiler, query: String): String =
    val unit = CompilationUnit.fromWvletString(query)
    try GenSQL.generateSQL(unit)(using c.compileSingleUnit(unit).context)
    finally c.releaseUnit(unit)

  private def write(file: Path, text: String): Unit = Files.writeString(file, text)

  test("should find files added, removed, and renamed between compiles") {
    val dir = newFolder()
    write(dir.resolve("a.wv"), "model a = { select 1 as x }")
    settle(dir)
    val c = compilerOf(dir)
    sqlOf(c, "from a") shouldContain "1 as x"
    namesOf(c) shouldBe List("a.wv")

    write(dir.resolve("b.wv"), "model b = { select 2 as y }")
    sqlOf(c, "from b") shouldContain "2 as y"
    namesOf(c) shouldBe List("a.wv", "b.wv")

    Files.move(dir.resolve("b.wv"), dir.resolve("c.wv"))
    namesOf(c) shouldBe List("a.wv", "c.wv")
    sqlOf(c, "from b") shouldContain "2 as y"

    // A file moved over another one keeps its own, older time
    val old = newFolder().resolve("old.wv")
    write(old, "model a = { select 5 as x }")
    Files.setLastModifiedTime(old, longAgo)
    Files.move(old, dir.resolve("a.wv"), StandardCopyOption.REPLACE_EXISTING)
    sqlOf(c, "from a") shouldContain "5 as x"

    Files.delete(dir.resolve("a.wv"))
    namesOf(c) shouldBe List("c.wv")
    sqlOf(c, "from a").contains("5 as x") shouldBe false
  }

  test("should forget the type class mappings of a deleted file") {
    val dir = newFolder()
    write(
      dir.resolve("jobs.wv"),
      """extend jobs as interval[long] = {
        |  def interval_start = started_at
        |  def interval_end = ended_at
        |}
        |""".stripMargin
    )
    write(dir.resolve("a.wv"), "model a = { select 1 as x }")
    settle(dir)
    val c        = compilerOf(dir)
    def mappings =
      val unit = CompilationUnit.fromWvletString("from a")
      try c.compileSingleUnit(unit).context.global.typeClassMappings.keys.toList
      finally c.releaseUnit(unit)
    mappings shouldBe List(("jobs", "interval"))
    Files.delete(dir.resolve("jobs.wv"))
    mappings shouldBe Nil
  }

  test("should find a file edited in a folder whose listing is kept") {
    val dir  = newFolder()
    val file = dir.resolve("a.wv")
    write(file, "model a = { select 1 as x }")
    settle(dir)
    val c = compilerOf(dir)
    sqlOf(c, "from a") shouldContain "1 as x"
    sqlOf(c, "from a") shouldContain "1 as x"
    write(file, "model a = { select 2 as x }")
    Files.setLastModifiedTime(file, FileTime.fromMillis(System.currentTimeMillis() + 60_000L))
    sqlOf(c, "from a") shouldContain "2 as x"
  }

  test("should find the first source file of a subfolder, also under a link") {
    val real = newFolder()
    val sub  = Files.createDirectories(real.resolve("sub"))
    val deep = Files.createDirectories(real.resolve("catalog/lake"))
    write(real.resolve("a.wv"), "model a = { select 1 as x }")
    write(sub.resolve("notes.txt"), "")
    val link = newFolder().resolve("link")
    Files.createSymbolicLink(link, real.toAbsolutePath)
    settle(real, sub, deep, deep.getParent)
    for c <- List(compilerOf(real), compilerOf(link)) do
      namesOf(c) shouldBe List("a.wv")
      write(sub.resolve("s.wv"), "model s = { select 3 as z }")
      write(deep.resolve("d.wv"), "model d = { select 4 as w }")
      namesOf(c).toSet shouldBe Set("a.wv", "s.wv", "d.wv")
      sqlOf(c, "from s") shouldContain "3 as z"
      List(sub.resolve("s.wv"), deep.resolve("d.wv")).foreach(Files.delete)
      settle(sub, deep)
      namesOf(c) shouldBe List("a.wv")
  }

  test("should list again a folder changed a moment ago, and a settled one only when it changes") {
    val dir = newFolder()
    write(dir.resolve("a.wv"), "")
    val folders = SourceFolders()
    def names   = folders.listSourceFiles(dir.toString).map(_.name).toSet
    val now     = Files.getLastModifiedTime(dir)
    names shouldBe Set("a.wv")
    write(dir.resolve("b.wv"), "")
    Files.setLastModifiedTime(dir, now)
    names shouldBe Set("a.wv", "b.wv")
    settle(dir)
    names shouldBe Set("a.wv", "b.wv")
    // Only the kept listing can miss a file added without a change of the folder's time
    write(dir.resolve("c.wv"), "")
    settle(dir)
    names shouldBe Set("a.wv", "b.wv")
  }

  test("should take a path as absolute when it is read as one") {
    Seq("/", "/a/b.csv", "\\", "\\a\\b.csv", "C:\\a", "C:/a").foreach(p =>
      (p, SourceIO.isAbsolutePath(p)) shouldBe (p, true)
    )
    Seq("", "a", "a/b.csv", "a\\b.csv", "../a", "c:a").foreach(p =>
      (p, SourceIO.isAbsolutePath(p)) shouldBe (p, false)
    )
    Seq("/", "\\").foreach(p => wvlet.uni.io.IOPath.parse(p).isAbsolute shouldBe true)
  }

end SourceIOTest
