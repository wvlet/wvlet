package wvlet.lang.cli

import wvlet.lang.api.WvletLangException
import wvlet.lang.dbt.DbtImporter
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import scala.jdk.CollectionConverters.*

/**
  * `wvlet import dbt` on spec/dbt/jaffle_shop: the converted models must return the rows that dbt
  * built from the same project (spec/dbt/jaffle_shop/expected, made by spec/dbt/regen-expected.sh)
  */
class WvletImportDbtTest extends UniTest:

  private val project = "spec/dbt/jaffle_shop"

  private lazy val outDir: String =
    val dir = Files.createTempDirectory("wvlet-import-dbt").resolve("jaffle_wv")
    val out = captureStdout {
      WvletMain.main(Array("import", "dbt", project, "-o", dir.toString))
    }
    debug(out)
    out shouldContain "7 models, 3 seeds, 15 data tests"
    out shouldContain "models/order_columns.wv"
    dir.toString

  private def expectedModels: List[Path] = Files
    .list(Path.of(project, "expected"))
    .iterator()
    .asScala
    .filter(_.toString.endsWith(".csv"))
    .toList
    .sortBy(_.toString)

  test("should return the rows dbt built for every converted model") {
    expectedModels.size shouldBe 6
    expectedModels.foreach { csv =>
      val model    = csv.getFileName.toString.stripSuffix(".csv")
      val expected = DbtRows.normalize(Files.readString(csv))
      val actual   = captureStdout {
        WvletMain.main(Array("run", "-w", outDir, "--format", "csv", s"from ${model}"))
      }
      DbtRows.normalize(actual) shouldBe expected
    }
  }

  test("should pass every converted data test") {
    val tests = Files.list(Path.of(outDir, "tests")).iterator().asScala.toList.sortBy(_.toString)
    tests.size shouldBe 6
    tests.foreach { t =>
      WvletMain.main(Array("run", "-w", outDir, "-f", s"tests/${t.getFileName}"))
    }
  }

  test("should build the converted models on the wvlet engine, inlining the staging views") {
    val out = captureStdout {
      WvletMain.main(Array("build", "-w", outDir))
    }
    out shouldContain "inlined into the models that read them"
    out shouldContain "stg_orders"
  }

  test("should build the converted models on DuckDB") {
    WvletMain.main(Array("build", "-w", outDir, "-t", "duckdb"))
  }

  test("should refuse to overwrite a non-empty folder without --force") {
    intercept[WvletLangException] {
      WvletMain.main(Array("import", "dbt", project, "-o", outDir))
    }.getMessage shouldContain "--force"
    WvletMain.main(Array("import", "dbt", project, "-o", outDir, "--force"))
  }

  test("should ask for the output folder") {
    intercept[WvletLangException] {
      WvletMain.main(Array("import", "dbt", project))
    }.getMessage shouldContain "-o <folder>"
  }

  test("should not read through a link out of the project") {
    val dir     = Files.createTempDirectory("wvlet-import-dbt-link")
    val outside = Files.createDirectory(dir.resolve("outside"))
    Files.writeString(outside.resolve("secret.sql"), "select 'hidden' as x")
    val project = Files.createDirectories(dir.resolve("project"))
    Files.writeString(
      project.resolve("dbt_project.yml"),
      "name: shop\nseed-paths: [\"linked/sub\"]\n"
    )
    Files.createDirectory(project.resolve("models"))
    Files.writeString(project.resolve("models/m.sql"), "select 1 as id")
    Files.createSymbolicLink(project.resolve("models/file.sql"), outside.resolve("secret.sql"))
    Files.createSymbolicLink(project.resolve("models/folder"), outside)
    Files.writeString(Files.createDirectory(outside.resolve("sub")).resolve("s.csv"), "a\n1\n")
    Files.createSymbolicLink(project.resolve("linked"), outside)
    Files.createSymbolicLink(project.resolve("packages.yml"), outside.resolve("secret.sql"))
    DbtImporter.readProjectFiles(project.toString).keySet shouldBe
      Set("dbt_project.yml", "models/m.sql")
  }

end WvletImportDbtTest
