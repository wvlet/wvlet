package wvlet.lang.cli

import wvlet.lang.api.WvletLangException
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

  // dbt and the wvlet engine print decimals with different trailing zeros
  private def normalize(csv: String): List[String] =
    csv
      .trim
      .linesIterator
      .map(
        _.split(",", -1)
          .map { v =>
            if v.matches("-?[0-9]+\\.[0-9]+") then
              BigDecimal(v).bigDecimal.stripTrailingZeros.toPlainString
            else
              v
          }
          .mkString(",")
      )
      .toList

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
      val expected = normalize(Files.readString(csv))
      val actual   = captureStdout {
        WvletMain.main(Array("run", "-w", outDir, "--format", "csv", s"from ${model}"))
      }
      val rows = normalize(actual)
      // The header first, then the rows in any order
      rows.headOption shouldBe expected.headOption
      rows.tail.sorted shouldBe expected.tail.sorted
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

end WvletImportDbtTest
