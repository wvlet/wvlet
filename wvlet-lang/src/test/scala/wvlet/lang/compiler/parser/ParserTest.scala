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
package wvlet.lang.compiler.parser

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.codegen.WvletGenerator
import wvlet.lang.model.plan.CallTool
import wvlet.lang.model.plan.Import
import wvlet.lang.model.plan.PackageDef
import wvlet.lang.model.plan.TableRef
import wvlet.lang.model.plan.Query
import wvlet.uni.test.UniTest

class ParserTest extends UniTest:
  test("parse package") {
    val p = WvletParser(CompilationUnit.fromWvletString("""package org.app.example
        |from A
        |""".stripMargin))
    val plan = p.parse()
    debug(plan)
    plan shouldMatch { case p: PackageDef =>
      p.statements shouldMatch { case List(Query(t: TableRef, _)) =>
        t.name.fullName shouldBe "A"
      }
    }
  }

  test("should reject import with a remote from source") {
    val p = WvletParser(
      CompilationUnit.fromWvletString("""import example.* from "github.com/wvlet/example"""")
    )
    val e = intercept[WvletLangException] {
      p.parse()
    }
    e.statusCode shouldBe StatusCode.SYNTAX_ERROR
    e.getMessage shouldContain "is not supported"
  }

  test("should reject empty brackets after a type and name the array type") {
    def error(query: String): String =
      val e = intercept[WvletLangException](
        WvletParser(CompilationUnit.fromWvletString(query)).parse()
      )
      e.statusCode shouldBe StatusCode.SYNTAX_ERROR
      e.getMessage

    error("from t select a::int[] as x") shouldContain "array[int]"
    error("from t select cast(a as string[]) as x") shouldContain "array[string]"
    error("from t select a::int[][] as x") shouldContain "array[int]"
    error("from t select a::array[] as x") shouldContain "array[] has no element type"
    error("type p = { ids: long[] }") shouldContain "array[long]"
    error("def f(x: long): long[] = [x]") shouldContain "array[long]"
    error("val t(xs: long[]) = [[[1]]]") shouldContain "array[long]"

    Seq("a::array[int]", "a::array[int][0]", "a::decimal[10,2]", "a::map[string,int]").foreach {
      e =>
        WvletParser(CompilationUnit.fromWvletString(s"from t select ${e} as x")).parse()
    }
  }

  test("should parse a from query on the line after an import") {
    val p = WvletParser(CompilationUnit.fromWvletString("""import example.*
        |from adults
        |""".stripMargin))
    val plan = p.parse()
    plan shouldMatch { case p: PackageDef =>
      p.statements shouldMatch { case List(_: Import, Query(t: TableRef, _)) =>
        t.name.fullName shouldBe "adults"
      }
    }
  }

  test("parse json scan") {
    val p = WvletParser(CompilationUnit.fromWvletString("""-- sample query
        |from 'sample.json'""".stripMargin))
    val plan = p.parse()
    debug(plan)
  }

  test("should parse a call statement with named tool arguments") {
    val p = WvletParser(
      CompilationUnit.fromWvletString(
        """call slack.post_message(channel: '#reports', text: 'hello')"""
      )
    )
    val plan = p.parse()
    debug(plan)
    plan shouldMatch { case p: PackageDef =>
      p.statements shouldMatch { case List(Query(c: CallTool, _)) =>
        c.qualifier.map(_.fullName) shouldBe Some("slack")
        c.toolName.fullName shouldBe "post_message"
        c.args.flatMap(_.name.map(_.name)) shouldBe List("channel", "text")
      }
    }
  }

  test("should parse a call statement with no arguments followed by query operators") {
    val p = WvletParser(CompilationUnit.fromWvletString("""call slack.refresh()
        |select status""".stripMargin))
    val plan = p.parse()
    debug(plan)
    var found = false
    plan.traverse { case c: CallTool =>
      found = true
      c.args shouldBe Nil
    }
    found shouldBe true
  }

  test("should parse a call statement without a qualifier as a call on the current database") {
    val p = WvletParser(CompilationUnit.fromWvletString("""call compact()"""))
    p.parse() shouldMatch { case p: PackageDef =>
      p.statements shouldMatch { case List(Query(c: CallTool, _)) =>
        c.qualifier shouldBe None
        c.toolName.fullName shouldBe "compact"
      }
    }
  }

  test("should print call statements with and without a qualifier") {
    def print(q: String): String =
      WvletGenerator().print(ParserPhase.parseOnly(CompilationUnit.fromWvletString(q))).trim
    print("call compact()") shouldBe "call compact()"
    print("call prod.compact()") shouldBe "call prod.compact()"
  }

end ParserTest
