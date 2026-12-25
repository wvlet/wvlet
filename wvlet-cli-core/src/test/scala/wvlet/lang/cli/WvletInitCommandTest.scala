package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WvletProject
import wvlet.uni.io.IO
import wvlet.uni.test.UniTest

/** `wvlet init` on the JVM, Node.js, and Native */
class WvletInitCommandTest extends UniTest:
  private def cli = WvletCli(WvletCliGlobalOption())

  private def newFolder(name: String): String =
    IO.createTempDirectory(prefix = "wvlet-init-test").resolve(name).path

  test("should create a project that builds and passes its data tests") {
    val dir = newFolder("shop")
    WvletInitCommand.init(dir) shouldContain "wvlet build"
    WvletProject.of(dir).name shouldBe Some("shop")

    // Throws when a model or a data test fails
    cli.build(WvletBuildOption(workFolder = dir))

    val rows =
      cli
        .runAllRows(
          WvletCliCompileOption(
            workFolder = dir,
            query = Some(
              s"import '${dir}/target/lstore/main' as built; from built.daily_revenue order by ordered_on"
            )
          ),
          Profile.defaultWvletProfile
        )
        .toTSV
    rows shouldContain "2026-01-05\t2\t155.50"
    rows shouldContain "2026-01-06\t1\t64.25"
    rows shouldContain "2026-01-07\t2\t228.90"
  }

  test("should fill an empty folder, and leave a folder with files alone") {
    val dir = newFolder("a")
    IO.createDirectoryIfNotExists(IO.path(dir))
    WvletInitCommand.init(dir)
    val readme = IO.path(dir, "README.md")
    IO.writeString(readme, "mine")

    val e = intercept[WvletLangException](WvletInitCommand.init(dir))
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "is not empty"
    IO.readString(readme) shouldBe "mine"
  }

  test("should keep hidden files, but accept a new Git repository") {
    val dir = newFolder("b")
    IO.createDirectoryIfNotExists(IO.path(dir, ".git"))
    val ignored = IO.path(dir, ".gitignore")
    IO.writeString(ignored, ".env")
    intercept[WvletLangException](WvletInitCommand.init(dir)).getMessage shouldContain
      "is not empty"
    IO.readString(ignored) shouldBe ".env"

    IO.deleteIfExists(ignored)
    WvletInitCommand.init(dir)
    IO.readString(ignored) shouldContain "target/"
  }

  test("should refuse a file and a missing folder name") {
    val file = newFolder("notes.txt")
    IO.writeString(IO.path(file), "text")
    intercept[WvletLangException](WvletInitCommand.init(file)).getMessage shouldContain "is a file"
    intercept[WvletLangException](WvletInitCommand.init("")).getMessage shouldContain
      "wvlet init <folder>"
  }

  test("should make a valid project name of any folder name") {
    WvletInitCommand.projectName("work/my-shop") shouldBe "my_shop"
    WvletInitCommand.projectName("2026 sales/") shouldBe "_2026_sales"
    WvletProject.isValidName(WvletInitCommand.projectName(".")) shouldBe true
  }

end WvletInitCommandTest
