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
import wvlet.lang.engine.catalog.HeldTable
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.uni.rx.Rx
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

  test("should ask for a table by its metadata file only") {
    val a = url("t/metadata/v1.metadata.json")
    engine.run(s"from '${a}'").missingFiles shouldBe Seq(a)
    HeldFiles.fail(a, "its file is not found")
    engine.run(s"from '${a}'").error.get shouldContain "its file is not found"
    HeldFiles.release(a)
    engine.run(s"from '${a}'").missingFiles shouldBe Seq(a)
    // A signed URL opens one file only, and metadata is never data
    engine.run(s"from '${a}?token=hush'").error.get.contains("hush") shouldBe false
    engine.run(s"from '${a}?token=hush'").missingFiles shouldBe Nil
  }

  test("should ask for a table's folder, and say what else a URL may be") {
    engine.run(s"from '${url("repairs")}'").missingFiles shouldBe Seq(url("repairs"))
    engine.run(s"from '${url("repairs.txt")}'").error.get shouldContain "metadata file"
    engine.run("from no_such_table").error.get.contains("metadata file") shouldBe false
  }

  test("should download and read the sample table, with its deletes") {
    val site  = SampleFiles.repairs
    val table = s"${SampleFiles.baseUrl}/repairs"
    def download(u: String, received: Int => Unit): Rx[Array[Byte]] =
      received(site(u).length)
      Rx.single(site(u))
    HeldTable
      .load(table, download)
      .map { t =>
        HeldFiles.hold(t)
        // 6 data files, 6 of deletes, and the metadata: 1 file, 1 list, and 3 manifests
        t.numFiles shouldBe 17
        val q = engine.run(
          s"from '${table}'\ngroup by part\nagg _.count as n, bike_type.count_distinct as b\norder by part"
        )
        q.error shouldBe None
        q.result.get.rows.map(_.flatten.mkString(",")) shouldBe
          IndexedSeq("brake,48,3", "chain,48,3", "light,48,3", "tire,48,3")
      }
  }

  test("should check each file of a table against the policy") {
    val site  = SampleFiles.repairs
    val top   = s"${SampleFiles.baseUrl}/repairs/"
    val table = s"${top}metadata/v3.metadata.json"
    val asked = scala.collection.mutable.ArrayBuffer.empty[String]
    def download(u: String, received: Int => Unit): Rx[Array[Byte]] =
      asked += u
      Rx.single(site(u))
    RemoteAccess.setProcessPolicy(RemoteAccessPolicy.allowPrefixes(Seq(s"${top}metadata/")))
    HeldTable
      .load(table, download)
      .map(_ => "")
      .recover { case e: Throwable =>
        e.getMessage
      }
      .map { e =>
        RemoteAccess.setProcessPolicy(RemoteAccessPolicy.Open)
        e shouldContain "not allowed"
        asked.nonEmpty shouldBe true
        asked.forall(_.startsWith(s"${top}metadata/")) shouldBe true
        // A held table is checked again when it is read
        val t = HeldTable.of(table, table, site)
        HeldFiles.hold(t)
        RemoteAccess.setProcessPolicy(RemoteAccessPolicy.allowPrefixes(Seq(s"${top}metadata/")))
        try engine.run(s"from '${table}'").error.get shouldContain "not allowed"
        finally RemoteAccess.setProcessPolicy(RemoteAccessPolicy.Open)
      }
  }

end RemoteFilesTest
