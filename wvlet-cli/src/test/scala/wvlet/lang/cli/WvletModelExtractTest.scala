package wvlet.lang.cli

import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

import java.nio.file.Files

/**
  * `wvlet model extract` reads a folder of .sql and .wv queries, prints the proposed models, and
  * writes them with the rewritten queries without touching the inputs
  */
class WvletModelExtractTest extends UniTest:

  test("should print and write a shared model for queries over the same table") {
    val dir     = Files.createTempDirectory("wvlet-model-extract")
    val queries = Files.createDirectory(dir.resolve("queries"))
    val q1      = "select a, sum(b) as s from t where c = 1 group by a"
    Files.writeString(queries.resolve("q1.sql"), q1)
    Files.writeString(queries.resolve("q2.wv"), "from t where c = 2 group by a agg b.max as m")
    val out     = dir.resolve("out")
    val printed = captureStdout {
      WvletMain.main(Array("model", "extract", queries.toString, "-o", out.toString))
    }
    debug(printed)
    printed shouldContain "model t_by_a = {"
    printed shouldContain "Wrote 3 files"
    Files.readString(out.resolve("t_by_a.wv")) shouldContain "where (c = 1 or c = 2)"
    Files.readString(out.resolve("q2.wv")) shouldContain "from t_by_a"
    Files.readString(queries.resolve("q1.sql")) shouldBe q1
  }

  test("should refuse to run without query files") {
    intercept[WvletLangException] {
      WvletMain.main(Array("model", "extract"))
    }
  }

end WvletModelExtractTest
