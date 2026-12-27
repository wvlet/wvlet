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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.vector.Field
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.Schema
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

/** The names of list, struct, and map types in the catalog ([[NestedTypeNames]]) */
class NestedTypeNamesTest extends UniTest:
  import PType.*

  test("should read back the nested types it writes") {
    Seq(
      ListT(Int64)                                                -> "long[]",
      ListT(ListT(Str))                                           -> "string[][]",
      ListT(Null)                                                 -> "null[]",
      ListT(TimeT)                                                -> "time[]",
      MapT(Str, Decimal(9, 2))                                    -> "map(string, decimal(9,2))",
      StructT(List("a" -> Int32, "B c" -> ListT(Decimal(38, 5)))) ->
        """struct("a" int, "B c" decimal(38,5)[])""",
      StructT(List("x\", \"y\")" -> Date, "" -> MapT(Date, StructT(List("[]" -> BinaryT))))) ->
        """struct("x"", ""y"")" date, "" map(date, struct("[]" binary)))"""
    ).foreach { (t, name) =>
      LogWarehouse.catalogName(t) shouldBe name
      LogWarehouse.ptypeOf(name) shouldBe t
      LogWarehouse.isTyped(name) shouldBe true
    }
  }

  test("should store a nested type that data files can't hold as any") {
    Seq(ListT(AnyT), StructT(Nil), StructT(List("a" -> IntervalT)), MapT(ListT(Int32), Int32))
      .foreach(t => LogWarehouse.catalogName(t) shouldBe "any")
  }

  test("should refuse a column type that the catalog has no name for, and commit nothing") {
    Seq(TimeT, IntervalT).foreach { t =>
      val w = new LogWarehouse("mem", LogCatalog.create(MemoryLogStorage()))
      val e = intercept[WvletLangException](
        w.create("t", Schema(IndexedSeq(Field("c", t))), Map.empty, replace = false)
      )
      e.getMessage shouldContain s"L-Store can't store a column of type ${t.name}"
      w.catalog.head shouldBe 0L
    }
  }

  test("should reject a name that isn't a nested type") {
    Seq(
      "[]",
      "foo[]",
      "long []",
      "map(long)",
      "map(long, long",
      "map(long, long))",
      "struct()",
      "struct(a long)",
      "struct(\"a\" long, )",
      "struct(\"a long)",
      "decimal(9[]",
      "struct(\"a\" long)x[]"
    ).foreach(n => intercept[WvletLangException](LogWarehouse.ptypeOf(n)))
  }

  test("should refuse decimal scales that no writer makes") {
    // The columns of other tools' files may have more digits than the engine's decimals
    Seq("decimal(18,18)", "decimal(38,45)", "decimal(38,2048)", "decimal(38,45)[]").foreach { n =>
      LogWarehouse.catalogName(LogWarehouse.ptypeOf(n)) shouldBe n
    }
    Seq(
      "decimal(9,2049)",
      "decimal(9,2147483647)",
      "decimal(9,99999999999)",
      "decimal(9,2147483647)[]",
      "struct(\"a\" decimal(9,2049))"
    ).foreach { n =>
      intercept[WvletLangException](LogWarehouse.ptypeOf(n)).getMessage shouldContain
        "Unknown column type"
    }
    intercept[WvletLangException](LogWarehouse.catalogName(Decimal(38, 2049)))
      .getMessage shouldContain "its scale is over 2048"
    LogWarehouse.catalogName(ListT(Decimal(38, 2049))) shouldBe "any"
  }

  test("should widen no nested type, and tell struct fields apart by case") {
    CatalogSemantics.widens("int[]", "int[]") shouldBe true
    CatalogSemantics.widens("int[]", "long[]") shouldBe false
    CatalogSemantics.widens("struct(\"a\" int)", "struct(\"A\" int)") shouldBe false
  }

  test("should give the fields inside a column ids of their own") {
    LogTable.fieldIdsOf(4, Int64) shouldBe Seq(5)
    val t = StructT(List("a" -> ListT(Int64), "m" -> MapT(Str, Int64)))
    LogTable.fieldIdsOf(0, t) shouldBe (1 +: (65537 to 65541))
    LogTable.fieldIdsOf(32765, ListT(Int64)) shouldBe Seq(32766, 32766 * 65536 + 1)
    LogTable.fieldIdsOf(32766, Int64) shouldBe Seq(32767)
    def refused(columns: (Int, PType)*) =
      intercept[WvletLangException](LogTable.checkFieldIds(columns)).getMessage shouldContain
        "too many"
    refused(32766 -> ListT(Int64))
    refused(0     -> ListT(Int64), 65535 -> Int64)
    LogTable.checkFieldIds(Seq(0 -> ListT(Int64), 65534 -> Int64))
    LogTable.checkFieldIds(Seq(0 -> Int64, 65536 -> Int64))
  }

end NestedTypeNamesTest
