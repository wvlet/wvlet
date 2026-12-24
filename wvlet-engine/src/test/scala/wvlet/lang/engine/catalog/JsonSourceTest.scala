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

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.analyzer.DataFilePath
import wvlet.lang.compiler.analyzer.JSONAnalyzer
import wvlet.lang.engine.vector.*
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*
import wvlet.uni.test.UniTest

import scala.util.Random
import scala.util.Try

/** JSON Lines files read in parts, against the rows and types of the same text read whole */
class JsonSourceTest extends UniTest:

  private def shown(v: Any): String =
    v match
      case null =>
        "null"
      case m: Map[?, ?] =>
        m.map((k, x) => s"${k}=${shown(x)}").mkString("{", ",", "}")
      case xs: Seq[?] =>
        xs.map(shown).mkString("[", ",", "]")
      case _ =>
        s"${v}:${v.getClass.getSimpleName}"

  private def shown(s: JsonSource, batches: Iterator[Batch]): String =
    val rows = batches.flatMap(b =>
      (0 until b.size).map(i => (0 until b.numColumns).map(c => shown(b.column(c).get(i))))
    )
    (s.schema.fields.map(f => f.name -> f.ptype), rows.toList).toString

  private def splits(s: JsonSource, spec: ScanSpec): Iterator[Batch] =
    s.scanSplits(spec)
      .fold(s.scan(spec)) { p =>
        p.rows.size shouldBe p.parts.size
        p.parts.iterator.flatMap(_())
      }

  private def withFile[A](bytes: Array[Byte])(body: String => A): A =
    val dir = FileSystem.createTempDirectory("json-source")
    try
      val p = dir.resolve("x.json")
      FileSystem.writeBytes(p, bytes)
      body(p.path)
    finally
      FileSystem.deleteRecursively(dir)

  private def randomValue(r: Random, depth: Int): String =
    r.nextInt(
      if depth == 0 then
        8
      else
        11
    ) match
      case 0 =>
        "null"
      case 1 =>
        r.nextBoolean().toString
      case 2 | 3 =>
        (r.nextInt(2000) - 1000).toString
      case 4 =>
        s"${r.nextInt(100)}.${r.nextInt(100)}"
      case 5 =>
        s"\"t${r.nextInt(100)}\""
      case 6 =>
        "\"é😀\\n\\\"{\\u00e9\""
      case 7 =>
        "\"\""
      case 8 =>
        Seq.fill(r.nextInt(3))(randomValue(r, depth - 1)).mkString("[", ", ", "]")
      case _ =>
        randomObject(r, depth - 1, r.nextInt(4))

  // Names may repeat in an object
  private def randomObject(r: Random, depth: Int, fields: Int): String = Seq
    .fill(fields)(s"\"${"abcdé".charAt(r.nextInt(5))}\": ${randomValue(r, depth)}")
    .mkString("{", ",", "}")

  private def randomText(r: Random): String =
    // Lines with columns of one type each, or of any shape
    val kinds = Seq.fill(1 + r.nextInt(4))(r.nextInt(5))
    val tidy  = r.nextBoolean()
    val lines =
      Seq.fill(r.nextInt(60)) {
        if tidy then
          kinds
            .zipWithIndex
            .map { (k, i) =>
              val v =
                k match
                  case 0 =>
                    r.nextInt(1000).toString
                  case 1 =>
                    s"${r.nextInt(1000)}.5"
                  case 2 =>
                    s"\"s${r.nextInt(1000)}\""
                  case 3 =>
                    s"{\"x\": ${r.nextInt(9)}, \"y\": \"z\"}"
                  case _ =>
                    "null"
              s"\"c${i}\":${v}"
            }
            .mkString("{", ",", "}")
        else
          r.nextInt(20) match
            case 0 =>
              ""
            case 1 =>
              " \t"
            case 2 =>
              "[1, 2]"
            case 4 =>
              // What the parser takes beyond strict JSON, and an integer of 19 digits
              "{\"a\": 1234567890123456789, /* x */ \"b\": 1e3,}"
            case 3 =>
              "  " + randomObject(r, 2, 2) + " "
            case _ =>
              randomObject(r, 2, r.nextInt(6))
      }
    lines.mkString(
      Seq("", "", " ", "\n").apply(r.nextInt(4)),
      Seq("\n", "\n", "\r\n").apply(r.nextInt(3)),
      Seq("", "\n", "\n\n ").apply(r.nextInt(3))
    )

  end randomText

  test("read a text cut into parts of any size as a whole text") {
    var inParts = 0
    (0 until 40).foreach { seed =>
      val r = Random(seed)
      (0 until 8).foreach { _ =>
        val text  = randomText(r)
        val clue  = s"seed ${seed}: ${text}"
        val bytes = text.getBytes("UTF-8")
        val whole = JsonSource("x", "x.json", Some(bytes))
        val want  = shown(whole, whole.scan(ScanSpec()))
        withFile(bytes) { path =>
          // Every part opens the file, so that a long text has at most about 30 of them
          val least = 1 + bytes.length / 30
          Seq(least, least + 1 + r.nextInt(10), 40 + r.nextInt(100)).foreach { partBytes =>
            val s = JsonSource(
              "x",
              path,
              parallel = r.nextBoolean(),
              partBytes = partBytes,
              fromBytes = r.nextInt(4) > 0
            )
            (clue, shown(s, s.scan(ScanSpec()))) shouldBe (clue, want)
            (clue, shown(s, splits(s, ScanSpec()))) shouldBe (clue, want)
            if s.scanSplits(ScanSpec()).isDefined then
              inParts += 1
            val columns = r.shuffle(whole.schema.names.toList).take(2)
            val spec    = ScanSpec(columns = Some(columns))
            (clue, shown(s, splits(s, spec))) shouldBe (clue, shown(whole, whole.scan(spec)))
            val asBytes = spec.copy(plainStringBytes = true)
            (clue, shown(s, splits(s, asBytes))) shouldBe (clue, shown(whole, whole.scan(spec)))
          }
        }
      }
    }
    inParts > 100 shouldBe true
  }

  test("read what bytes can't tell as the parser does") {
    val lines = Seq(
      """{"d": 1.5, "s": "a", "\ud800": 1}""",
      """{"d": -0, "s": "\ud83d", "?": 2}""",
      """{"d": -0.0, "s": "\ud83c", "?": 3}""",
      """{"d": null, "s": null}""",
      """{"d": 7, "s": "?"}"""
    )
    val bytes = lines.mkString("\n").getBytes("UTF-8")
    val whole = JsonSource("x", "x.json", Some(bytes))
    withFile(bytes) { path =>
      for
        partBytes <- Seq(1, 40, bytes.length - 1)
        asBytes   <- Seq(true, false)
      do
        val s = JsonSource("x", path, partBytes = partBytes)
        s.schema.names shouldBe whole.schema.names
        val rows = splits(s, ScanSpec(plainStringBytes = asBytes))
        shown(s, rows) shouldBe shown(whole, whole.scan(ScanSpec()))
    }
  }

  private def uniqueNames(v: JSONValue): JSONValue =
    v match
      case o: JSONObject =>
        JSONObject(JsonRows.fieldsOf(o).map((k, x) => k -> uniqueNames(x)).toSeq)
      case a: JSONArray =>
        JSONArray(a.v.map(uniqueNames))
      case other =>
        other

  test("read whole numbers with a fraction in arrays as doubles, on Scala.js too") {
    val text  = """{"d": [1.0, 2.0], "o": {"x": [3.0]}, "s": 4.0}"""
    val types = List("d" -> "double[]", "o" -> "struct(x double[])", "s" -> "double")
    val bytes = (text + "\n" + text).getBytes("UTF-8")
    withFile(bytes) { path =>
      Seq(JsonSource("x", "x.json", Some(bytes)), JsonSource("x", path, partBytes = 10)).foreach {
        s =>
          s.schema.fields.map(f => f.name -> f.ptype.name).toList shouldBe types
      }
      JSONAnalyzer
        .analyzeJSONFile(path, DataFilePath(DataFilePath.Format.JSONL, None))
        .fields
        .map(f => f.name.name -> PType.fromDataType(f.dataType).name)
        .toList shouldBe types
    }
  }

  test("give arrays the type that all their elements have in common") {
    val text =
      """{"s": ["a", null], "n": [1, 2], "d": [1, 2.5], "o": [{"x": 1}, {"y": [true]}], "ll": [[1], []]}
        |{"s": [], "n": null, "d": [3], "o": [{"x": 0.5, "z": null}], "ll": [[2.5], null]}
        |{"e": [], "t": [1, "a"], "m": [1, true], "f": {"a": null, "b": []}}""".stripMargin
    val s = JsonSource("x", "x.json", Some(text.getBytes("UTF-8")))
    s.schema.fields.map(f => s"${f.name} ${f.ptype}") shouldBe
      Vector(
        "s string[]",
        "n long[]",
        "d double[]",
        "o struct(x double, y boolean[], z null)[]",
        "ll double[][]",
        "e null[]",
        "t string[]",
        "m any[]",
        "f struct(a null, b null[])"
      )
    // Doubles as tenths, since Scala.js prints 1.0 as 1
    def cell(v: Any): String =
      v match
        case null =>
          "null"
        case m: Map[?, ?] =>
          m.map((k, x) => s"${k}=${cell(x)}").mkString("{", ",", "}")
        case xs: Seq[?] =>
          xs.map(cell).mkString("[", ",", "]")
        case l: Long =>
          s"${l}L"
        case d: Double =>
          s"${(d * 10).round}/10"
        case _ =>
          v.toString
    val rows =
      s.scan(ScanSpec())
        .flatMap(b => (0 until b.size).map(i => b.row(i).map(cell).mkString(" ")))
        .toList
    rows(0) shouldBe
      "[a,null] [1L,2L] [10/10,25/10] [{x=10/10,y=null,z=null},{x=null,y=[true],z=null}] " +
      "[[10/10],[]] null null null null"
    rows(2) shouldBe "null null null null null [] [1,a] [1L,true] {a=null,b=[]}"
  }

  test("merge types in any grouping to the same type") {
    val r               = Random(7)
    def typeOf(): PType =
      TypeInference.typeOf(JSON.parse(s"[${randomValue(r, 3)}]")) match
        case PType.ListT(t) =>
          t
        case other =>
          other
    (0 until 5000).foreach { _ =>
      val (a, b, c) = (typeOf(), typeOf(), typeOf())
      val left      = TypeInference.merge(TypeInference.merge(a, b), c)
      val right     = TypeInference.merge(a, TypeInference.merge(b, c))
      (a, b, c, left) shouldBe (a, b, c, right)
    }
  }

  test("find the types at compile time that the rows are read with") {
    (0 until 200).foreach { seed =>
      val r = Random(seed)
      // Each name once: the compiler sees every value of a repeated name, and a row the last one
      val rows = Seq
        .fill(1 + r.nextInt(6))(JSON.parse(randomObject(r, 3, r.nextInt(5))))
        .map(uniqueNames(_).toJSON)
      withFile(rows.mkString("[", ",\n", "]").getBytes("UTF-8")) { path =>
        val compiled                    = JSONAnalyzer.analyzeJSONFile(path).fields
        val read                        = JsonSource("x", path).schema.fields
        def shownType(t: PType): String =
          t match
            // A column of only nulls is read as text
            case PType.Null =>
              PType.Str.name
            case other =>
              other.name
        (
          seed,
          compiled.map(f => (f.name.name, shownType(PType.fromDataType(f.dataType)))).toList
        ) shouldBe (seed, read.map(f => (f.name, f.ptype.name)).toList)
      }
    }
  }

  test("read an array or a single object whole, whatever its size") {
    Seq(
      "[{\"a\": 1},\n{\"a\": 2.5}]",
      " \n[\n{\"a\": 1}]",
      "{\"a\": 1,\n \"b\": {\n\"c\": 2}}",
      "{\"a\": 1} {\"a\": 2}"
    ).foreach { text =>
      withFile(text.getBytes("UTF-8")) { path =>
        val whole = JsonSource("x", "x.json", Some(text.getBytes("UTF-8")))
        val s     = JsonSource("x", path, partBytes = 3)
        shown(s, s.scan(ScanSpec())) shouldBe shown(whole, whole.scan(ScanSpec()))
        s.scanSplits(ScanSpec()) shouldBe None
      }
    }
  }

  test("read malformed UTF-8 as replacement characters") {
    val line = "{\"a\": \"".getBytes ++ Array[Byte](0xe9.toByte, 'x') ++ "\"}\n".getBytes
    withFile(line ++ line) { path =>
      val s = JsonSource("x", path, partBytes = 5)
      s.scan(ScanSpec()).flatMap(b => (0 until b.size).map(b.column(0).get)).toList shouldBe
        List("\ufffdx", "\ufffdx")
    }
  }

  test("fail for a line that isn't JSON, also when it is in a later part") {
    val text = "{\"a\": 1}\n" * 50 + "{\"a\": \n" + "{\"a\": 1}\n" * 50
    withFile(text.getBytes("UTF-8")) { path =>
      Seq(true, false).foreach { parallel =>
        Try(JsonSource("x", path, parallel = parallel, partBytes = 100).schema).isFailure shouldBe
          true
      }
    }
  }

  test("count the rows of a file, also when no column is read") {
    withFile(("{\"a\": 1}\n" * 100).getBytes("UTF-8")) { path =>
      val s = JsonSource("x", path, partBytes = 64)
      s.isReadInParts shouldBe true
      s.estimatedRows shouldBe Some(100L)
      s.scan(ScanSpec(columns = Some(Nil))).map(_.size).sum shouldBe 100
      s.scanSplits(ScanSpec()).exists(_.parts.size > 5) shouldBe true
      JsonSource("x", path, parallel = false, partBytes = 64).scanSplits(ScanSpec()) shouldBe None
    }
  }

  test("hold a line of many parts only once") {
    val text = ("{\"a\": 1}\n" + s"{\"a\": \"${"x" * 1000000}\"}\n" + "{\"a\": 2}\n" * 3).getBytes(
      "UTF-8"
    )
    var longReads = 0
    val input     =
      new TextInput:
        def size: Long                                 = text.length
        def reading[A](body: TextInput.Reader => A): A = TextInput
          .ofBytes(text)
          .reading { r =>
            var bytes = 0
            val a     = body(
              new TextInput.Reader:
                def read(position: Long, buffer: Array[Byte], offset: Int, length: Int): Int =
                  bytes += length
                  r.read(position, buffer, offset, length)
                def changed: Exception = r.changed
            )
            // Only the part that has the line reads all of it
            if bytes > 20000 then
              longReads += 1
            a
          }
    val layout = JsonLayout.of(input, parallel = false, partBytes = 10000).get
    layout.rows shouldBe 5L
    // One is the check for a text of lines, which reads 64 KB at a time
    longReads shouldBe 2
  }

  test("describe whether a file is read in parallel") {
    withFile("{\"a\": 1}\n".getBytes("UTF-8")) { path =>
      Seq(true, false).foreach { parallel =>
        val d = JsonSource("x", path, parallel = parallel).descriptor.get
        SourceDescriptor.open(d).asInstanceOf[JsonSource].parallel shouldBe parallel
        val f = JsonSource("x", path, fromBytes = parallel).descriptor.get
        SourceDescriptor.open(f).asInstanceOf[JsonSource].fromBytes shouldBe parallel
      }
    }
  }

  test("fail when a large file changes between its two reads") {
    val text = "{\"a\": 1}\n" * 100
    withFile(text.getBytes("UTF-8")) { path =>
      val s = JsonSource("x", path, partBytes = 50)
      s.schema.names shouldBe Vector("a")
      FileSystem.writeBytes(IOPath.parse(path), (text + "{\"a\": 2}\n").getBytes("UTF-8"))
      val e = intercept[WvletLangException](s.scan(ScanSpec()).foreach(_ => ()))
      e.getMessage shouldContain "isn't the version that the query planned with"
    }
  }

end JsonSourceTest
