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
package wvlet.lang.compiler.dispatch

import wvlet.lang.compiler.lsp.StdLibReference
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import scala.jdk.CollectionConverters.*

/** Keeps `AgreedFunctions` the functions whose examples all gave the Wvlet engine's results */
class AgreedFunctionsTest extends UniTest:

  /** A documented example is about its function, and an edge case about the last it calls */
  private def namesOf(example: String): Set[String] =
    val documented = StdLibReference.entries.filter(_.examples.contains(example)).map(_.name)
    if documented.nonEmpty then
      documented.toSet
    else
      """\.([a-z_][a-z_0-9]*)""".r.findAllMatchIn(example).map(_.group(1)).toList.lastOption.toSet

  private def agreed(engine: String): List[String] =
    val refused =
      Files
        .readAllLines(Paths.get(s"spec/stdlib-agreement/${engine}.tsv"))
        .asScala
        .filter(_.nonEmpty)
        .flatMap(line => namesOf(line.split("\t", 2)(1)))
        .toSet
    StdLibReference
      .entries
      .groupBy(_.name)
      .collect {
        // Every overload needs an example
        case (name, entries) if entries.forall(_.examples.nonEmpty) && !refused.contains(name) =>
          name.toLowerCase
      }
      .toList
      .sorted

  test("should list the functions that agree in spec/stdlib-agreement") {
    def field(engine: String) =
      s"  val ${engine}: Set[String] = Set(\n" +
        agreed(engine).map(n => s"    \"${n}\"").mkString(",\n") + "\n  )\n"
    val file = Paths.get(
      "wvlet-lang/src/main/scala/wvlet/lang/compiler/dispatch/AgreedFunctions.scala"
    )
    val now    = Files.readString(file)
    val header = now.substring(0, now.indexOf("object AgreedFunctions:"))
    val text   = s"${header}object AgreedFunctions:\n${field("trino")}\n${field("hive")}"
    val next   = Paths.get("target/AgreedFunctions.scala")
    Files.createDirectories(next.getParent)
    Files.writeString(next, text)
    // Compared by names, since scalafmt formats the file
    if AgreedFunctions.trino.toList.sorted != agreed("trino") ||
      AgreedFunctions.hive.toList.sorted != agreed("hive")
    then
      fail(s"${file} is out of date. Copy ${next} and format it")
  }

  test("should leave out the functions whose results differ") {
    AgreedFunctions.trino.contains("upper") shouldBe true
    AgreedFunctions.trino.intersect(Set("format", "median", "max_by", "gcd")) shouldBe Set.empty
    AgreedFunctions.hive.intersect(Set("format", "approx_quantile", "transform")) shouldBe Set.empty
  }

end AgreedFunctionsTest
