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

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.Name
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.ArrayType
import wvlet.lang.model.DataType.FixedSizeArrayType
import wvlet.lang.model.DataType.GenericType
import wvlet.lang.model.DataType.IntConstant
import wvlet.lang.model.DataType.MapType
import wvlet.lang.model.DataType.TimestampField
import wvlet.lang.model.DataType.UnresolvedTypeParameter
import wvlet.uni.test.UniTest

class DataTypeParserTest extends UniTest:

  private def parse(s: String): DataType = DataType.parse(s)

  test("parse primitives") {
    DataType
      .knownPrimitiveTypes
      .foreach { (typeName, tpe) =>
        test(s"parse ${typeName}") {
          parse(typeName.name)
        }
      }
  }

  test("parse generic types") {
    DataType
      .knownGenericTypeNames
      .foreach { typeName =>
        test(s"parse ${typeName}") {
          parse(typeName.name) shouldMatch { case g: GenericType =>
            g.typeName shouldBe typeName
          }
        }
      }
  }

  test("parse timestamp") {
    parse("timestamp") shouldBe DataType.TimestampType(TimestampField.TIMESTAMP, false, None)
    parse("timestamp with time zone") shouldBe
      DataType.TimestampType(TimestampField.TIMESTAMP, true)
    parse("timestamp(0) with time zone") shouldBe
      DataType.TimestampType(TimestampField.TIMESTAMP, true, Some(IntConstant(0)))
  }

  test("parse timestamp without time zone") {
    parse("timestamp without time zone") shouldBe
      DataType.TimestampType(TimestampField.TIMESTAMP, false, None)
    parse("timestamp(1) without time zone") shouldBe
      DataType.TimestampType(TimestampField.TIMESTAMP, false, Some(IntConstant(1)))
  }

  test("parse time") {
    parse("time") shouldBe DataType.TimestampType(TimestampField.TIME, false, None)
    parse("time with time zone") shouldBe DataType.TimestampType(TimestampField.TIME, true)
    parse("time(0) with time zone") shouldBe
      DataType.TimestampType(TimestampField.TIME, true, Some(IntConstant(0)))
    parse("time without time zone") shouldBe
      DataType.TimestampType(TimestampField.TIME, false, None)
    parse("time(1) without time zone") shouldBe
      DataType.TimestampType(TimestampField.TIME, false, Some(IntConstant(1)))
  }

  test("parse decimal types") {
    parse("decimal(10,2)") shouldBe DataType.DecimalType(IntConstant(10), IntConstant(2))
    parse("decimal(10,0)") shouldBe DataType.DecimalType(IntConstant(10), IntConstant(0))
  }

  test("parse numeric as SQL's alias of decimal") {
    parse("numeric(16,2)") shouldBe DataType.DecimalType(IntConstant(16), IntConstant(2))
    parse("NUMERIC(10)") shouldBe DataType.DecimalType(IntConstant(10), IntConstant(0))
  }

  test("parse decimal") {
    parse("decimal") shouldBe DataType.DecimalType(IntConstant(18), IntConstant(3))
    parse("decimal(10)") shouldBe DataType.DecimalType(IntConstant(10), IntConstant(0))
  }

  test("parse the name of a field with a double quote") {
    parse("struct(\"a\"\"b\" integer, \"c\" varchar)").toString shouldBe "struct(a\"b:int,c:string)"
  }

  test("invalid decimal types") {
    intercept[WvletLangException] {
      parse("decimal(10,2,3)")
    }
  }

  test("parse any") {
    parse("any") shouldBe DataType.AnyType
  }

  test("parse array") {
    parse("array(int)") shouldBe ArrayType(DataType.IntType)
  }

  test("parse map") {
    parse("map(string,any)") shouldBe MapType(DataType.StringType, DataType.AnyType)
  }

  test("parse duckdb list type") {
    parse("integer[]") shouldBe ArrayType(DataType.IntType)
    parse("integer[10]") shouldBe FixedSizeArrayType(DataType.IntType, 10)
  }

  test("parse DuckDB lists of any type") {
    parse("decimal(10,2)[]") shouldBe
      ArrayType(DataType.DecimalType(IntConstant(10), IntConstant(2)))
    parse("TIMESTAMP WITH TIME ZONE") shouldBe
      DataType.TimestampType(TimestampField.TIMESTAMP, true)
    parse("timestamp with time zone[]") shouldBe
      ArrayType(DataType.TimestampType(TimestampField.TIMESTAMP, true))
    parse("map(varchar, integer)[]") shouldBe
      ArrayType(MapType(DataType.getPrimitiveType("varchar"), DataType.IntType))
    parse("integer[][3]") shouldBe FixedSizeArrayType(ArrayType(DataType.IntType), 3)
  }

  test("read the structs of a result as records, as the engine names them") {
    def describe(s: String): String =
      val t = DataTypeParser.parseResultType(s)
      t.isResolved shouldBe true
      t.typeDescription
    describe("STRUCT(k VARCHAR, n INTEGER)[]") shouldBe "array(record(k:string,n:int))"
    describe("STRUCT(a STRUCT(k VARCHAR), b STRUCT(d DECIMAL(10,2), ts TIMESTAMP))[]") shouldBe
      "array(record(a:record(k:string),b:record(d:decimal(10,2),ts:timestamp)))"
    describe("STRUCT(\"first name\" VARCHAR, xs INTEGER[])") shouldBe
      "record(first name:string,xs:array(int))"
    describe("STRUCT(at TIMESTAMP WITH TIME ZONE, \"date\" DATE)") shouldBe
      "record(at:timestamp,date:date)"
    describe("STRUCT(\"firstName\" VARCHAR, \"null\" INTEGER, n \"NULL\")") shouldBe
      "record(firstName:string,null:int,n:null)"
    describe("struct(integer, timestamp without time zone)") shouldBe "record(int,timestamp)"
  }

  test("parse trino timestamp types") {
    parse("timestamp") shouldBe DataType.TimestampType(TimestampField.TIMESTAMP, false, None)
    parse("timestamp with time zone") shouldBe
      DataType.TimestampType(TimestampField.TIMESTAMP, true)
    parse("timestamp(0) with time zone") shouldBe
      DataType.TimestampType(TimestampField.TIMESTAMP, true, Some(IntConstant(0)))
    parse("timestamp without time zone") shouldBe
      DataType.TimestampType(TimestampField.TIMESTAMP, false, None)
    parse("timestamp(1) without time zone") shouldBe
      DataType.TimestampType(TimestampField.TIMESTAMP, false, Some(IntConstant(1)))
    parse("time") shouldBe DataType.TimestampType(TimestampField.TIME, false, None)
    parse("time with time zone") shouldBe DataType.TimestampType(TimestampField.TIME, true)
    parse("time(0) with time zone") shouldBe
      DataType.TimestampType(TimestampField.TIME, true, Some(IntConstant(0)))
    parse("time without time zone") shouldBe
      DataType.TimestampType(TimestampField.TIME, false, None)
    parse("time(1) without time zone") shouldBe
      DataType.TimestampType(TimestampField.TIME, false, Some(IntConstant(1)))
  }

  test("parse varchar(x) with type variables") {
    parse("varchar(x)") shouldBe
      DataType.VarcharType(Some(DataType.TypeVariable(Name.typeName("x"))))
  }

  test("parse char and char(1)") {
    parse("char") shouldBe DataType.CharType(None)
    parse("char(1)") shouldBe DataType.CharType(Some(IntConstant(1)))
  }

  test("parse varchar(1)") {
    parse("varchar(1)") shouldBe DataType.VarcharType(Some(IntConstant(1)))
  }

  test("parse generic array") {
    parse("array(T)") shouldBe ArrayType(DataType.TypeVariable(Name.typeName("T")))
    parse("array(x)") shouldBe ArrayType(DataType.TypeVariable(Name.typeName("x")))
  }

  test("parse timestamp with type variables") {
    parse("timestamp(x)") shouldBe
      DataType.TimestampType(
        TimestampField.TIMESTAMP,
        false,
        Some(DataType.TypeVariable(Name.typeName("x")))
      )
  }

  test("parse date") {
    parse("date") shouldBe DataType.DateType
  }

  test("resolve primitive type arguments of bracketed array and map types") {
    // Function signatures such as `def f: array[long]` pass bracketed names as type parameters
    def param(name: String) = UnresolvedTypeParameter(name, None)
    DataTypeParser.parse("array", List(param("long"))) shouldBe ArrayType(DataType.LongType)
    DataTypeParser.parse("map", List(param("string"), param("long"))) shouldBe
      MapType(DataType.StringType, DataType.LongType)
  }

  test("keep generic type arguments of bracketed array types unresolved") {
    DataTypeParser.parse("array", List(UnresolvedTypeParameter("A", None))) shouldBe
      ArrayType(UnresolvedTypeParameter("A", None))
  }

end DataTypeParserTest
