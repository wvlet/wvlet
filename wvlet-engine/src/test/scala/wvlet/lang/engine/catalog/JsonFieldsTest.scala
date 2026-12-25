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

import wvlet.lang.engine.vector.PType
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*
import wvlet.uni.test.UniTest

import scala.util.Random
import scala.util.Try

class JsonFieldsTest extends UniTest:
  private val atoms = IndexedSeq(
    "null",
    "true",
    "false",
    "0",
    "-0",
    "12",
    "-7",
    "1.5",
    "-0.25",
    "1e3",
    "2E-2",
    "1.0e+2",
    "123456789012345678",
    "1234567890123456789",
    "99999999999999999999",
    "\"\"",
    "\"a\"",
    "\"é😀\"",
    "\"x\\n\\u00e9\\\\\"",
    "\"{[,:\"",
    "[]",
    "{}",
    "[1, 2.5]",
    "[null]"
  )

  private def value(r: Random, depth: Int): String =
    r.nextInt(
      if depth == 0 then
        6
      else
        8
    ) match
      case 6 =>
        Seq.fill(r.nextInt(3))(value(r, depth - 1)).mkString("[", " , ", "]")
      case 7 =>
        obj(r, depth - 1)
      case _ =>
        atoms(r.nextInt(atoms.size))

  private def obj(r: Random, depth: Int): String =
    val names = IndexedSeq("a", "b", "cc", "é", "a\\n", "")
    Seq
      .fill(r.nextInt(4))(
        s"\"${names(r.nextInt(names.size))}\"${" " * r.nextInt(2)}:${value(r, depth)}"
      )
      .mkString(
        "{",
        if r.nextBoolean() then
          ","
        else
          " ,\t"
        ,
        "}"
      )

  // Text that is JSON, almost JSON, or what the parser takes beyond JSON
  private def mutated(r: Random, s: String): String =
    val pieces = IndexedSeq(
      ",",
      "}",
      "]",
      "{",
      "\"",
      "\\",
      "0",
      ".",
      "-",
      "e",
      "/**/",
      "//",
      " ",
      "\u0001",
      "tru",
      ":"
    )
    val i = r.nextInt(s.length + 1)
    r.nextInt(3) match
      case 0 =>
        s.patch(i, pieces(r.nextInt(pieces.size)), 0)
      case 1 =>
        s.patch(i, "", 1)
      case _ =>
        s.patch(i, pieces(r.nextInt(pieces.size)), 1)

  private def types(r: Random): PType = TypeInference.columnType(
    Seq
      .fill(r.nextInt(3))(
        TypeInference.typeOf(JSON.parse(obj(r, 1).replace("99999999999999999999", "9")))
      )
      .foldLeft(PType.Null: PType)(TypeInference.merge)
  )

  test("find the fields that the parser finds, or leave the line to it") {
    var accepted = 0
    var left     = 0
    var fitting  = 0
    (0 until 20000).foreach { seed =>
      val r    = Random(seed)
      val text =
        val s = obj(r, 2)
        if r.nextInt(3) == 0 then
          mutated(r, s).trim
        else
          s
      // Not at the start of the buffer, and not at its end
      val b      = s"xx${text}yy".getBytes("UTF-8")
      val fields = JsonFields()
      if !fields.scan(b, 2, b.length - 2) then
        left += 1
      else
        accepted += 1
        val parsed = JSON.parse(text).asInstanceOf[JSONObject].v
        val found  = (0 until fields.count).map { i =>
          String(b, fields.nameStarts(i), fields.nameEnds(i) - fields.nameStarts(i), "UTF-8") ->
            JsonLines.parseValue(b, fields.starts(i), fields.ends(i))
        }
        (text, found.map((k, v) => k -> v.toJSON)) shouldBe
          (text, parsed.map((k, v) => k -> v.toJSON).toIndexedSeq)
        val t = types(r)
        parsed
          .zipWithIndex
          .foreach { case ((_, v), i) =>
            if fields.fits(fields.starts(i), t) then
              fitting += 1
              (text, i, TypeInference.merge(t, TypeInference.typeOf(v))) shouldBe (text, i, t)
          }
    }
    accepted > 8000 shouldBe true
    left > 2000 shouldBe true
    fitting > 1000 shouldBe true
  }

  test("accept common lines") {
    val fields = JsonFields()
    Seq(
      """{"id":1,"price":17.05,"name":"a\"b","ok":true,"none":null,"item":{"x":[1,2]}}""",
      """{ "é" : "é" , "b" : -1.5e10 }""",
      "{}"
    ).foreach { line =>
      val b = line.getBytes("UTF-8")
      (line, fields.scan(b, 0, b.length)) shouldBe (line, true)
    }
  }

  test("tell that a value of the known type fits") {
    val fields = JsonFields()
    val b      = """{"a":{"x":1,"y":[{"z":2}],"w":null}}""".getBytes("UTF-8")
    fields.scan(b, 0, b.length) shouldBe true
    val exact =
      TypeInference.typeOf(JSON.parse(String(b, "UTF-8"))) match
        case PType.StructT(List((_, t))) =>
          t
        case other =>
          fail(s"unexpected type ${other}")
    fields.fits(fields.starts(0), exact) shouldBe true
    fields.fits(fields.starts(0), PType.AnyT) shouldBe true
    fields.fits(fields.starts(0), PType.Int64) shouldBe false
    fields.fits(fields.starts(0), PType.StructT(List("x" -> PType.Int64))) shouldBe false
  }

end JsonFieldsTest
