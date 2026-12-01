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
package wvlet.lang.engine.catalog

import wvlet.lang.engine.exec.RemoteCall
import wvlet.lang.engine.exec.RemoteTooLargeException
import wvlet.uni.io.Gzip
import wvlet.uni.test.UniTest

class RemoteTextTest extends UniTest:
  test("should tell text files by their names") {
    Seq(
      "https://h/a.csv",
      "https://h/a.TSV",
      "https://h/d/a.json",
      "s3://b/a.jsonl",
      "s3://b/a.ndjson.gz",
      "https://h/a.b.csv.gz"
    ).foreach(p => (p, RemoteText.isTextFile(p)) shouldBe (p, true))
    Seq(
      "https://h.csv",
      "https://h/a.csv/",
      "https://h/a.csv/b",
      "https://h/a.csv?x=1",
      "https://h/a?x=b.csv",
      "https://h/a#b.csv",
      "https://h/*.csv",
      "https://h/{a,b}.csv",
      "https://h/[a].csv",
      "https://h/a.csv.zst",
      "https://h/a.parquet",
      "https://h/v1.metadata.json",
      "https://h/v1.METADATA.JSON",
      "https://h/.csv"
    ).foreach(p => (p, RemoteText.isTextFile(p)) shouldBe (p, false))
  }

  private val bytes = Array.tabulate[Byte](200000)(i => (i * 31 % 251).toByte)

  test("should gunzip every member up to the limit") {
    val z = Gzip.compress(bytes)
    RemoteCall.gunzip(z, bytes.length).toSeq shouldBe bytes.toSeq
    RemoteCall.gunzip(z ++ z, bytes.length * 2).toSeq shouldBe (bytes ++ bytes).toSeq
    RemoteCall.gunzip(Gzip.compress(Array.emptyByteArray), 1).length shouldBe 0
    intercept[RemoteTooLargeException](RemoteCall.gunzip(z, bytes.length - 1))
    intercept[RemoteTooLargeException](RemoteCall.gunzip(z ++ z, bytes.length * 2 - 1))
  }

  test("should refuse broken gzip data") {
    val z   = Gzip.compress(bytes)
    val bad = z.clone
    bad(z.length - 6) = (bad(z.length - 6) ^ 1).toByte
    Seq(z.dropRight(1), z.take(5), z.take(z.length / 2), bad, bytes, Array.emptyByteArray).foreach {
      b =>
        intercept[java.io.IOException](RemoteCall.gunzip(b, 1000000))
    }
  }

end RemoteTextTest
