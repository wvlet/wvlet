/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.engine
package bench

import wvlet.lang.compiler.parser.ParserPhase
import wvlet.uni.test.UniTest

import java.nio.file.Files

class ParseBenchTest extends UniTest:
  import ParseBench.*

  private val text = Text("a.wv", "-- first\nfrom t\nselect a, b -- last\n")

  test("should show a comment that moved to another node") {
    val plan   = ParserPhase.parseOnly(text.unit)
    val before = planText(plan)
    before shouldBe planText(ParserPhase.parseOnly(text.unit))
    val nodes = plan.collectAllNodes
    val c     = nodes.flatMap(_.comments).head
    nodes.find(n => n.comments.isEmpty).foreach(_.withComment(c))
    (planText(plan) == before) shouldBe false
  }

  test("should show other spans, tokens, and values") {
    val dump = dumpOf(text)
    Seq(
      text.content.replace("a, b", "a,  b"),
      text.content.replace("b", "c"),
      text.content.replace("-- last", "-- LAST")
    ).foreach(s => (dumpOf(text.copy(content = s)) == dump) shouldBe false)
  }

  test("should write the same dump for two runs, without object addresses") {
    val dumps = (1 to 2).map { _ =>
      val dir = Files.createTempDirectory("parse-dump")
      dump(ParseBenchOption(outDir = dir.toString))
      Files.readString(dir.resolve("parse-dump.txt"))
    }
    (dumps(0) == dumps(1)) shouldBe true
    """[\w$]@[0-9a-f]{6,}\b""".r.findFirstIn(dumps(0)) shouldBe None
    dumps(0) shouldContain "==== stdlib/"
  }

  test("should report the first pass, the warm time, and the allocation") {
    val dir = Files.createTempDirectory("parse-bench")
    run(ParseBenchOption(warmup = 0, measure = 0, outDir = dir.toString))
    val lines = Files.readString(dir.resolve("parse.tsv")).linesIterator.toSeq
    lines.head shouldContain "engine_median_ms"
    lines.tail.map(_.takeWhile(_ != '\t')) shouldBe
      Seq("wv first pass", "sql first pass", "wv", "wv stdlib", "wv scan", "sql", "sql scan")
  }

end ParseBenchTest
