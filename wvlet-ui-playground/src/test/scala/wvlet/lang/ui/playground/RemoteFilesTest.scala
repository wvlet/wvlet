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
package wvlet.lang.ui.playground

import wvlet.lang.engine.catalog.HeldFiles
import wvlet.uni.test.UniTest

/** Queries over files that the page downloads before it runs them */
class RemoteFilesTest extends UniTest:
  private val engine                                   = PlaygroundEngine(0.001)
  private def url(name: String)                        = s"https://files.invalid/${name}"
  private def hold(name: String, text: String): String =
    HeldFiles.hold(url(name), text.getBytes("UTF-8"))
    url(name)

  test("should ask for the files of a query before running it") {
    val (a, b) = (url("ask_a.jsonl"), url("ask_b.parquet"))
    val out    = engine.run(s"from '${a}' as a join '${b}' as b on a.x = b.x select a.x")
    out.isLoading shouldBe true
    out.error shouldBe None
    out.missingFiles.toSet shouldBe Set(a, b)
  }

  test("should ask for the files of a model and of a subquery") {
    val (a, b) = (url("model.json"), url("sub.csv"))
    val out    = engine.run(s"model m = { from '${a}' }\nfrom m where x in (from '${b}' select y)")
    out.missingFiles.toSet shouldBe Set(a, b)
  }

  test("should run over downloaded files") {
    val a = hold(
      "run.jsonl",
      "{\"x\": 1, \"o\": {\"n\": \"one\"}}\n{\"x\": 2, \"o\": {\"n\": \"two\"}}\n"
    )
    val b   = hold("run.csv", "x,y\n1,10\n2,20\n")
    val out = engine.run(
      s"from '${a}' as a join '${b}' as b on a.x = b.x select a.o.n as n, y order by y"
    )
    out.error shouldBe None
    out.result.get.rows.map(_.flatten) shouldBe IndexedSeq(Seq("one", "10"), Seq("two", "20"))
    out.sql shouldContain a
  }

  test("should read the bytes of a file that is held again") {
    val a = hold("again.csv", "x\n1\n")
    engine.run(s"from '${a}'").result.get.totalRows shouldBe 1
    hold("again.csv", "x,z\n1,2\n3,4\n")
    val r = engine.run(s"from '${a}'").result.get
    r.totalRows shouldBe 2
    r.columns.map(_.name) shouldBe Seq("x", "z")
  }

  test("should show why a download failed, only for a query that reads the file") {
    val a = url("failed.json")
    HeldFiles.fail(a, "no such file")
    engine.run(s"from '${a}'").error.get shouldContain "no such file"
    engine.run(s"from '${a}'\n;\nfrom region").error shouldBe None
    HeldFiles.release(a)
    engine.run(s"from '${a}'").missingFiles shouldBe Seq(a)
  }

  test("should show an error for a broken file") {
    val a = hold("broken.parquet", "<html>not parquet</html>")
    engine.run(s"from '${a}'").error.isDefined shouldBe true
    val b = hold("broken.json", "<html>")
    engine.run(s"from '${b}'").error.isDefined shouldBe true
  }

  test("should not ask for what the engine can't read") {
    HeldFiles.isReadable("https://h/x.parquet") shouldBe true
    HeldFiles.isReadable("https://h/x.parquet?sig=1") shouldBe false
    HeldFiles.isReadable("https://h/*.parquet") shouldBe false
    HeldFiles.isReadable("https://h/x.json.gz") shouldBe false
    HeldFiles.isReadable("https://h/x.txt") shouldBe false
    HeldFiles.isReadable("s3://b/x.parquet") shouldBe false
    HeldFiles.isReadable("x.json") shouldBe false
  }

end RemoteFilesTest
