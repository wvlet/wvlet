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
package wvlet.lang.compiler.codegen

import wvlet.uni.test.UniTest
import wvlet.lang.api.{StatusCode, WvletLangException}
import wvlet.lang.compiler.{CompilationUnit, Compiler, CompilerOptions, WorkEnv}

class ModelExpansionTest extends UniTest:

  private def generateSQL(wv: String): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv(".")))
    val unit     = CompilationUnit.fromWvletString(wv)
    val result   = compiler.compileSingleUnit(unit)
    // The version in the header may have any digit
    GenSQL.withoutHeader(GenSQL.generateSQL(unit)(using result.context))

  /** Reads the rows of `[[7]]`, and no model by its name */
  private def readsSeven(sql: String): Unit =
    val text = sql.replaceAll("\\s+", " ").replace("( ", "(").replace(" )", ")")
    text shouldContain "(values (7))"
    text shouldNotContain "from m"

  private val rows = "from [[1, 2]] as t(a, b)"

  test("use the default of a parameter without an argument") {
    val model = s"model m(x: int = 1, y: int = 2) = { ${rows} where a = x and b = y }"
    generateSQL(s"${model}\nfrom m") shouldContain "a = 1 and b = 2"
    generateSQL(s"${model}\nfrom m(5)") shouldContain "a = 5 and b = 2"
    generateSQL(s"${model}\nfrom m(y = 5)") shouldContain "a = 1 and b = 5"
    // A val in a default, and a function with the name of a val
    generateSQL(
      s"val abs = 7\nmodel m(x: int = abs(-3)) = { ${rows} where a = x }\nfrom m"
    ) shouldContain "a = abs(-3)"
    generateSQL(s"val k = 7\nmodel m(x: int = k) = { ${rows} where a = x }\nfrom m") shouldContain
      "a = 7"
  }

  test("report an unknown, a repeated, and a missing argument") {
    val model = s"model m(x: int, y: int = 2) = { ${rows} where a = x and b = y }"
    for (call, message) <- Seq(
        "m(1, z = 1)" -> "has no parameter 'z'",
        "m(1, x = 2)" -> "is given twice",
        "m(1, 2, 3)"  -> "takes 2 arguments, but 3 were given",
        "m"           -> "Missing argument for parameter 'x' of model m",
        "m(y = 1)"    -> "Missing argument for parameter 'x' of model m"
      )
    do
      val e = intercept[WvletLangException](generateSQL(s"${model}\nfrom ${call}"))
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage shouldContain message
  }

  test("call a function that has the name of a val or a parameter") {
    generateSQL(s"val abs = 2000\n${rows} select abs(a) as y, abs as z") shouldContain
      "abs(a) as y, 2000 as z"
    generateSQL(
      s"model m(abs: int) = { ${rows} select abs(a) as y, abs as z }\nfrom m(3)"
    ) shouldContain "abs(a) as y, 3 as z"
  }

  test("report a user error for a self-recursive model reference") {
    val e = intercept[WvletLangException] {
      generateSQL("""model model_self = {
          |  from model_self
          |}
          |
          |from model_self
          |""".stripMargin)
    }
    e.statusCode shouldBe StatusCode.RECURSIVE_MODEL_REFERENCE
    e.getMessage shouldContain "model_self -> model_self"
  }

  test("report a user error with the cycle path for mutually recursive models") {
    val e = intercept[WvletLangException] {
      generateSQL("""model model_a = {
          |  from model_b
          |}
          |
          |model model_b = {
          |  from model_a
          |}
          |
          |from model_a
          |""".stripMargin)
    }
    e.statusCode shouldBe StatusCode.RECURSIVE_MODEL_REFERENCE
    e.getMessage shouldContain "model_a -> model_b -> model_a"
  }

  test("report a user error for a model that reads itself through a parameter") {
    val e = intercept[WvletLangException] {
      generateSQL("""model f(tbl: any) = {
          |  from tbl
          |}
          |
          |model g = {
          |  from f(g)
          |}
          |
          |from g
          |""".stripMargin)
    }
    e.statusCode shouldBe StatusCode.RECURSIVE_MODEL_REFERENCE
  }

  test("report a user error for models that read each other through a computed name") {
    val e = intercept[WvletLangException] {
      generateSQL("""model f(id: int) = {
          |  from s`p_${id}`
          |}
          |
          |from f(0)
          |select as p_0
          |
          |from f(0)
          |""".stripMargin)
    }
    e.statusCode shouldBe StatusCode.RECURSIVE_MODEL_REFERENCE
    // The rows of p_0 stand in its place, so it isn't in the path
    e.getMessage shouldContain "detected: f -> f"
  }

  test("report the path of models that read each other through a computed name") {
    val e = intercept[WvletLangException] {
      generateSQL("""model f(id: int) = {
          |  from s`g_${id}`
          |}
          |
          |model g_0 = {
          |  from h
          |}
          |
          |model h = {
          |  from f(0)
          |}
          |
          |from g_0
          |""".stripMargin)
    }
    e.statusCode shouldBe StatusCode.RECURSIVE_MODEL_REFERENCE
    e.getMessage shouldContain "g_0 -> h -> f -> g_0"
  }

  test("report the path of models from the one whose body names them") {
    val e = intercept[WvletLangException] {
      generateSQL("""model f(id: int) = {
          |  from s`g_${id}`
          |}
          |
          |model g_0 = {
          |  from h
          |}
          |
          |model h = {
          |  from f(0)
          |}
          |
          |from f(0)
          |""".stripMargin)
    }
    e.statusCode shouldBe StatusCode.RECURSIVE_MODEL_REFERENCE
    e.getMessage shouldContain "f -> g_0 -> h -> f -> g_0"
  }

  test("report every model of a cycle that reads one of them with several arguments") {
    val e = intercept[WvletLangException] {
      generateSQL("""model f(id: int) = {
          |  from s`p_${id}`
          |}
          |
          |model k(id: int) = {
          |  from s`q_${id}`
          |}
          |
          |from f(1)
          |select as p_0
          |
          |from k(0)
          |select as p_1
          |
          |from f(2)
          |select as q_0
          |
          |from f(0)
          |select as p_2
          |
          |from f(0)
          |""".stripMargin)
    }
    e.statusCode shouldBe StatusCode.RECURSIVE_MODEL_REFERENCE
    e.getMessage shouldContain "detected: f -> k -> f -> f -> f"
  }

  test("expand a chain of models that are read through a parameter") {
    // Node.js and Scala Native have less stack to print the nested query
    val length =
      if isScalaJVM then
        60
      else
        30
    val chain = (1 to length).map(i => s"model m${i} = {\n  from f(m${i - 1})\n}").mkString("\n\n")
    val sql   = generateSQL(s"""model f(tbl: any) = {
         |  from tbl
         |}
         |
         |model m0 = {
         |  from [[7]] as t(x)
         |}
         |
         |${chain}
         |
         |from m${length}
         |""".stripMargin)
    readsSeven(sql)
  }

  test("read a model again with another argument through a computed name") {
    val sql = generateSQL("""model f(id: int) = {
        |  from s`p_${id}`
        |}
        |
        |from [[7]] as t(x)
        |select as p_0
        |
        |from f(0)
        |select as p_1
        |
        |from f(1)
        |""".stripMargin)
    readsSeven(sql)
  }

  test("read a model again in the model given as its argument") {
    val sql = generateSQL("""model f(tbl: any) = {
        |  from tbl
        |}
        |
        |model nums = {
        |  from [[7]] as t(x)
        |}
        |
        |model g = {
        |  from f(nums)
        |}
        |
        |from f(g)
        |""".stripMargin)
    readsSeven(sql)
  }

  test("resolve model arguments passed through nested models") {
    val sql = generateSQL("""model nums = {
        |  from [[1], [2], [3]] as t(x)
        |}
        |
        |model filter_min(min_x: int) = {
        |  from nums
        |  where x >= min_x
        |}
        |
        |model filter_via(bound: int) = {
        |  from filter_min(min_x = bound)
        |}
        |
        |from filter_via(bound = 2)
        |""".stripMargin)
    sql shouldContain "x >= 2"
    sql shouldNotContain "min_x"
    sql shouldNotContain "bound"
  }

  test("shadow an outer val with a model parameter of the same name") {
    val sql = generateSQL("""val bound = 100
        |
        |model people = {
        |  from [[10, 'a'], [25, 'b'], [30, 'c']] as person(age, name)
        |}
        |
        |model adults(bound: int) = {
        |  from people
        |  where age >= bound
        |}
        |
        |from adults(bound = 18)
        |""".stripMargin)
    sql shouldContain "age >= 18"
    sql shouldNotContain "age >= 100"
  }

  test("report a distinct error for a deep but non-recursive model chain") {
    // Build a chain of 101 distinct models: m0 -> m1 -> ... -> m100, exceeding the
    // maxModelExpansionDepth safety net without any cycle
    val depth     = 101
    val modelDefs = (0 until depth)
      .map { i =>
        if i == 0 then
          s"model m0 = { from [[1]] as t(x) }"
        else
          s"model m${i} = { from m${i - 1} }"
      }
      .mkString("\n")
    val e = intercept[WvletLangException] {
      generateSQL(s"""${modelDefs}
          |from m${depth - 1}
          |""".stripMargin)
    }
    e.statusCode shouldBe StatusCode.MODEL_EXPANSION_LIMIT_EXCEEDED
  }

  test("report a user error when a model is called with too many arguments") {
    val e = intercept[WvletLangException] {
      generateSQL("""model filter_min(min_x: int) = {
          |  from [[1], [2], [3]] as t(x)
          |  where x >= min_x
          |}
          |
          |from filter_min(1, 2)
          |""".stripMargin)
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "takes 1 arguments, but 2 were given"
  }

  test("expand a diamond-shaped model reference without a false cycle error") {
    val sql = generateSQL("""model base = {
        |  from [[1], [2]] as t(x)
        |}
        |
        |model left_ref = {
        |  from base
        |}
        |
        |model right_ref = {
        |  from base
        |}
        |
        |from left_ref
        |join right_ref on left_ref.x = right_ref.x
        |""".stripMargin)
    sql.split("values \\(1\\), \\(2\\)").length shouldBe 3
  }

end ModelExpansionTest
