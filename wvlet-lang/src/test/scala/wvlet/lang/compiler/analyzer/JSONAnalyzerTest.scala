package wvlet.lang.compiler.analyzer

import wvlet.lang.compiler.SourceIO
import wvlet.lang.model.DataType
import wvlet.lang.model.RelationType
import wvlet.uni.io.FileSystem
import wvlet.uni.io.Gzip
import wvlet.uni.test.UniTest

/**
  * Cross-platform tests for [[JSONAnalyzer]] record sampling. The sampler is pure Scala (uni's
  * JSONScanner), so the same expectations hold on JVM, JS, and Native.
  */
class JSONAnalyzerTest extends UniTest:

  private def columnTypes(rel: RelationType): Map[String, DataType] =
    rel.fields.map(f => f.name.name -> f.dataType).toMap

  private def records(n: Int): String = (0 until n)
    .map(i => s"""{"id": ${i}, "name": "u${i}"}""")
    .mkString("[", ",\n", "]")

  test("infer schema from a top-level array") {
    val types = columnTypes(
      JSONAnalyzer.analyzeJSONContent(records(3), isJsonLines = false, sampleSize = 10)
    )
    types shouldBe Map("id" -> DataType.LongType, "name" -> DataType.StringType)
  }

  test("infer schema from a single top-level object") {
    val types = columnTypes(
      JSONAnalyzer.analyzeJSONContent(
        """{"id": 1, "score": 1.5, "ok": true}""",
        isJsonLines = false,
        sampleSize = 10
      )
    )
    types shouldBe
      Map("id" -> DataType.LongType, "score" -> DataType.DoubleType, "ok" -> DataType.BooleanType)
  }

  test("stop scanning after the sample size is reached") {
    // A field that first appears past the sample limit must not be part of the schema, and the
    // sampled records must be the first ones (id values 0..limit-1)
    val json = (0 until 100)
      .map { i =>
        if i < 50 then
          s"""{"id": ${i}}"""
        else
          s"""{"id": ${i}, "late": "x"}"""
      }
      .mkString("[", ",", "]")
    val types = columnTypes(
      JSONAnalyzer.analyzeJSONContent(json, isJsonLines = false, sampleSize = 50)
    )
    types shouldBe Map("id" -> DataType.LongType)

    // Without the limit the late field is visible
    val all = columnTypes(
      JSONAnalyzer.analyzeJSONContent(json, isJsonLines = false, sampleSize = 1000)
    )
    all shouldBe Map("id" -> DataType.LongType, "late" -> DataType.StringType)
  }

  test("keep nested arrays intact while sampling") {
    val json  = """[{"id": 1, "tags": ["a", "b", "c", "d"]}, {"id": 2, "tags": []}]"""
    val types = columnTypes(
      JSONAnalyzer.analyzeJSONContent(json, isJsonLines = false, sampleSize = 1)
    )
    types shouldBe Map("id" -> DataType.LongType, "tags" -> DataType.ArrayType(DataType.StringType))
  }

  test("analyze a JSON file from the spec folder") {
    val types = columnTypes(JSONAnalyzer.analyzeJSONFile("spec/basic/person.json"))
    types shouldBe
      Map("id" -> DataType.LongType, "name" -> DataType.StringType, "age" -> DataType.LongType)
  }

  test("sample a JSON file with more records than the sample size") {
    val path = "target/json-analyzer-test/large.json"
    SourceIO.writeString(path, records(200))
    try
      val types = columnTypes(
        JSONAnalyzer.analyzeJSONFile(
          path,
          DataFilePath(DataFilePath.Format.JSON, None),
          sampleSize = 20
        )
      )
      types shouldBe Map("id" -> DataType.LongType, "name" -> DataType.StringType)
    finally
      SourceIO.deleteFile(path)
  }

  test("sample JSON Lines records") {
    val jsonl = (0 until 100)
      .map { i =>
        if i < 10 then
          s"""{"id": ${i}}"""
        else
          s"""{"id": ${i}, "late": true}"""
      }
      .mkString("\n")
    val types = columnTypes(
      JSONAnalyzer.analyzeJSONContent(jsonl, isJsonLines = true, sampleSize = 10)
    )
    types shouldBe Map("id" -> DataType.LongType)
  }

  test("type a nested value as one column") {
    val json =
      """{"a": {"x": 1, "in": {"y": "p"}}, "b": [{"z": 1}], "c": null, "d": {}, "e": null}
      |{"a": {"x": 2.5, "w": true}, "b": [], "c": null, "d": {}, "e": 3}
      |{"a": null, "b": null, "c": null, "d": null, "e": null}""".stripMargin
    val rel = JSONAnalyzer.analyzeJSONContent(json, isJsonLines = true)
    rel.fields.map(f => f.name.name -> f.dataType.typeDescription).toList shouldBe
      List(
        "a" -> "record(x:double,in:record(y:string),w:boolean)",
        "b" -> "array(record(z:long))",
        "c" -> "null",
        "d" -> "any",
        "e" -> "long"
      )
  }

  test("type mixed values by all of them, not by the most frequent") {
    val json =
      """{"t": [1, 2, "a"], "a": [1, true], "n": 1, "s": 1, "e": [], "l": [1]}
        |{"t": [], "a": [], "n": 2.5, "s": "x", "e": [null], "l": 1}
        |{"t": [], "a": [], "n": 3, "s": 2, "e": [], "l": 2}""".stripMargin
    val rel = JSONAnalyzer.analyzeJSONContent(json, isJsonLines = true)
    rel.fields.map(f => f.name.name -> f.dataType.typeDescription).toList shouldBe
      List(
        "t" -> "array(string)",
        "a" -> "array(any)",
        "n" -> "double",
        "s" -> "string",
        "e" -> "array(null)",
        "l" -> "any"
      )
  }

  test("type a file by its start as by the whole file") {
    val records = (0 until 60).map(i =>
      if i < 40 then
        s"""{"id": ${i}, "né": "é${i}", "s": {"a": [${i}]}}"""
      else
        s"""{"id": "x${i}", "late": true}"""
    )
    val texts = Seq(
      records.mkString("\n")                              -> true,
      records.mkString("\n\n", "\r\n", "\n")              -> true,
      records.mkString("[", ",\n", "]")                   -> false,
      records.mkString("\n")                              -> false,
      s"""{"rows": ${records.mkString("[", ",", "]")}}""" -> false
    )
    val dir = FileSystem.createTempDirectory("wvlet-json")
    try texts
        .zipWithIndex
        .foreach { case ((text, isJsonLines), i) =>
          val file = dir / s"t${i}.json"
          FileSystem.writeBytes(file, text.getBytes("UTF-8"))
          val gzipped = dir / s"t${i}.json.gz"
          FileSystem.writeBytes(gzipped, Gzip.compress(text.getBytes("UTF-8")))
          for
            sample <- Seq(1, 10, 41, 60, 100)
            first  <- Seq(1, 7, 100, 1000, 100000)
          do
            val whole = columnTypes(JSONAnalyzer.analyzeJSONContent(text, isJsonLines, sample))
            val typed = columnTypes(
              JSONAnalyzer.analyzePrefix(file.path, isJsonLines, sample, first)
            )
            (i, sample, first, typed) shouldBe (i, sample, first, whole)
            val gunzipped = columnTypes(
              JSONAnalyzer.analyzePrefix(gzipped.path, isJsonLines, sample, first, isGzip = true)
            )
            (i, sample, first, gunzipped) shouldBe (i, sample, first, whole)
            // A path as written on Windows, which plain files accept on each platform
            val windowsPath = gzipped.path.replace('/', '\\')
            columnTypes(
              JSONAnalyzer.analyzePrefix(windowsPath, isJsonLines, sample, first, isGzip = true)
            ) shouldBe whole
        }
    finally FileSystem.deleteRecursively(dir)
  }

end JSONAnalyzerTest
