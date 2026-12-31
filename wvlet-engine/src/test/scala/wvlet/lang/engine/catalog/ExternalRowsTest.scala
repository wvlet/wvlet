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

import wvlet.lang.engine.vector.*
import wvlet.lang.model.DataType
import wvlet.uni.test.UniTest

/** Converting rows of other engines and source connectors into engine tables */
class ExternalRowsTest extends UniTest:

  test("should type text rows by their source column types") {
    val schema = StringRows.schemaOf(
      Seq(
        "id"   -> DataType.LongType,
        "d"    -> DataType.DateType,
        "amt"  -> DataType.parse("decimal(10,2)"),
        "ok"   -> DataType.BooleanType,
        "tags" -> DataType.parse("array(varchar)")
      )
    )
    schema.types shouldBe
      IndexedSeq(PType.Int64, PType.Date, PType.Decimal(10, 2), PType.Bool, PType.Str)
    val b = StringRows.toBatch(
      schema,
      Seq(
        Seq(Some("1"), Some("2026-01-02"), Some("3.50"), Some("true"), Some("[a, b]")),
        Seq(Some("2"), None, None, Some("false"), None)
      )
    )
    b.size shouldBe 2
    b.column(0).get(1) shouldBe 2L
    b.column(1).get(0) shouldBe ValueOps.parseDate("2026-01-02")
    b.column(1).isNull(1) shouldBe true
    ValueOps.toBigDecimal(b.column(2).get(0)).toPlainString shouldBe "3.50"
    b.column(3).get(1) shouldBe false
    b.column(4).get(0) shouldBe "[a, b]"
  }

  test("should read binary values as escapes or as base64") {
    val schema = StringRows.schemaOf(
      Seq("b" -> DataType.parse("varbinary"), "c" -> DataType.parse("blob"))
    )
    schema.types shouldBe IndexedSeq(PType.BinaryT, PType.BinaryT)
    val abc  = Blob.utf8("abc")
    val sent = StringRows.toBatch(schema, Seq(Seq(Some("YWJj"), None)), isBase64 = true)
    sent.column(0).get(0) shouldBe abc
    sent.column(1).isNull(0) shouldBe true
    StringRows.toBatch(schema, Seq(Seq(Some("a\\x62c"), None))).column(0).get(0) shouldBe abc
  }

  test("should keep a time-zoned timestamp as text") {
    val schema = StringRows.schemaOf(
      Seq("ts" -> DataType.TimestampType(DataType.TimestampField.TIMESTAMP, withTimeZone = true))
    )
    schema.types shouldBe IndexedSeq(PType.Str)
  }

  test("should build a table of JSON rows typed by a schema") {
    val schema = Schema(
      IndexedSeq(Field("name", PType.Str), Field("n", PType.Int64), Field("day", PType.Date))
    )
    val t = JsonRows.toMemTable(
      "t",
      Iterator("""{"name":"a","n":1,"day":"2026-01-02","extra":true}""", """{"n":2}"""),
      Some(schema)
    )
    t.schema.names shouldBe IndexedSeq("name", "n", "day")
    val b = t.scan(ScanSpec()).next()
    b.size shouldBe 2
    b.column(0).get(0) shouldBe "a"
    b.column(0).isNull(1) shouldBe true
    b.column(1).get(1) shouldBe 2L
    b.column(2).get(0) shouldBe ValueOps.parseDate("2026-01-02")
  }

  test("should infer columns of JSON rows without a schema") {
    val t = JsonRows.toMemTable("t", Iterator("""{"a":1,"b":"x"}""", """{"a":2.5}"""))
    t.schema.names shouldBe IndexedSeq("a", "b")
    t.schema.types shouldBe IndexedSeq(PType.Float64, PType.Str)
  }

  private def jsonFile(records: String*): JsonSource = JsonSource(
    "t",
    "t.json",
    held = Some(records.mkString("\n").getBytes("UTF-8"))
  )

  test("should infer structs with the fields of every record of a file") {
    val records = List(
      """{"a":{"y":1,"in":{"p":1}},"b":null,"c":{},"d":{"x":1}}""",
      """{"a":{"z":true,"y":2.5,"in":{"p":"s"}},"b":null,"c":{},"d":3}"""
    )
    val t  = jsonFile(records*)
    val in = PType.StructT(List("p" -> PType.Str))
    t.schema.types shouldBe
      IndexedSeq(
        PType.StructT(List("y" -> PType.Float64, "in" -> in, "z" -> PType.Bool)),
        PType.Str,
        PType.AnyT,
        PType.AnyT
      )
    val a = t.scan(ScanSpec()).next().column(0)
    a.get(0).asInstanceOf[Map[String, Any]].toList shouldBe
      List("y" -> 1.0, "in" -> Map("p" -> "1"), "z" -> null)
    a.get(1).asInstanceOf[Map[String, Any]].toList shouldBe
      List("y" -> 2.5, "in" -> Map("p" -> "s"), "z" -> true)

    // Rows of a connector may lack a field that others have
    JsonRows.toMemTable("t", records.iterator).schema.types.head shouldBe PType.AnyT
  }

  test("should not infer a struct of many keys") {
    val keys = (1 to 150).map(i => s""""k${i}":1""").mkString(",")
    val more = (151 to 300).map(i => s""""k${i}":1""").mkString(",")
    jsonFile(s"""{"a":{${keys}}}""", s"""{"a":{${more}}}""").schema.types shouldBe
      IndexedSeq(PType.AnyT)
  }

  test("should build an empty table with the schema's columns") {
    val schema = Schema(IndexedSeq(Field("x", PType.Int64)))
    val t      = JsonRows.toMemTable("t", Iterator.empty, Some(schema))
    t.schema.names shouldBe IndexedSeq("x")
    t.estimatedRows shouldBe Some(0L)
  }

end ExternalRowsTest
