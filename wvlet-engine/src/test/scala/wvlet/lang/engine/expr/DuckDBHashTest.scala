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
package wvlet.lang.engine.expr

import wvlet.lang.engine.vector.PType
import wvlet.uni.test.UniTest

import scala.collection.immutable.ListMap

/** DuckDBHash against values DuckDB 2.0.1's hash() returns */
class DuckDBHashTest extends UniTest:
  private def unsigned(h: Long): String = java.lang.Long.toUnsignedString(h)

  test("should hash integers and strings as DuckDB does") {
    unsigned(DuckDBHash.hash(42)) shouldBe "7199933130570745587"
    unsigned(DuckDBHash.hash(1L)) shouldBe "4717996019076358352"
    unsigned(DuckDBHash.hash(1.toShort)) shouldBe "4717996019076358352"
    unsigned(DuckDBHash.hash(1.toByte)) shouldBe "4717996019076358352"
    unsigned(DuckDBHash.hash("ab")) shouldBe "12355297858342501949"
    // Narrower integers than BIGINT hash as unsigned 32 bits
    unsigned(DuckDBHash.hash(-2)) shouldBe "17329441623906548031"
    unsigned(DuckDBHash.hash((-2).toShort)) shouldBe "17329441623906548031"
    unsigned(DuckDBHash.hash((-2).toByte)) shouldBe "17329441623906548031"
    unsigned(DuckDBHash.hash(-2L)) shouldBe "391848476256295582"
  }

  test("should hash texts of any length as DuckDB does") {
    Seq(
      ""                 -> "5104928228550385088",
      "abcdefgh"         -> "10586210142991718607",
      "abcdefghi"        -> "1262670456059653342",
      "abcdefghijklmnop" -> "282108676135603331",
      "日本語テキスト"          -> "17499578874870902973"
    ).foreach { (s, expected) =>
      (s -> unsigned(DuckDBHash.hash(s))) shouldBe (s -> expected)
    }
  }

  private def hashAll(vs: Any*): Long = DuckDBHash.hashAll(
    vs.toArray,
    vs.map(_ => PType.AnyT).toIndexedSeq
  )

  test("should combine the hashes of several values as DuckDB does") {
    unsigned(hashAll(42, 1)) shouldBe "15939545652191236702"
    unsigned(hashAll(42L, 1L)) shouldBe "15939545652191236702"
    unsigned(hashAll(7, "ab")) shouldBe "8298745331865035290"
  }

  test("should hash lists, structs, and maps as DuckDB does") {
    def hash(t: PType, v: Any): String = unsigned(DuckDBHash.hashOf(v, t))
    val longs                          = PType.ListT(PType.Int64)
    hash(longs, Seq(1L)) shouldBe "4717996019076358352"
    hash(longs, Seq(1L, 2L)) shouldBe "6530802887144669425"
    hash(longs, Seq(1L, 2L, 3L, 4L, 5L)) shouldBe "6649915151332802727"
    hash(longs, Seq(null)) shouldBe "13787848793156543929"
    // An empty list hashes as NULL
    hash(longs, Nil) shouldBe "13787848793156543929"
    hash(longs, null) shouldBe "13787848793156543929"
    hash(PType.ListT(longs), Seq(Seq(1L), Seq(2L, 3L))) shouldBe "3168151700479660323"
    // A list of a type known only at run time
    hash(PType.AnyT, Seq(1L, 2L)) shouldBe "6530802887144669425"

    val struct = PType.StructT(List("i" -> PType.Int32, "s" -> PType.Str))
    hash(struct, ListMap("i" -> 5, "s" -> "string")) shouldBe "312378390946197788"
    hash(struct, ListMap("i" -> -2, "s" -> null)) shouldBe "13311620765177879553"
    hash(struct, null) shouldBe "18212156630472451589"

    val map = PType.MapT(PType.Int32, PType.Str)
    hash(map, ListMap(1 -> "TGTA")) shouldBe "7235425910004250312"
    hash(map, ListMap(1 -> "CGGT", 2 -> "CCTC")) shouldBe "1011047862598495049"
    hash(map, ListMap.empty) shouldBe "13787848793156543929"
  }

  test("should thread the preceding hash through structs and lists as DuckDB does") {
    def hash(vs: (Any, PType)*): String = unsigned(
      DuckDBHash.hashAll(vs.map(_._1).toArray, vs.map(_._2).toIndexedSeq)
    )
    val (int, ints) = (PType.Int32, PType.ListT(PType.Int32))
    hash(
      7                                   -> int,
      ListMap("a" -> 1, "b" -> Seq(2, 3)) -> PType.StructT(List("a" -> int, "b" -> ints)),
      "x"                                 -> PType.Str
    ) shouldBe "12619953925233263100"
    hash(ListMap("l" -> Nil, "i" -> 7) -> PType.StructT(List("l" -> ints, "i" -> int))) shouldBe
      "4240507715043081206"
    hash(
      1                                              -> int,
      ListMap("a" -> ListMap("b" -> null, "c" -> 2)) ->
        PType.StructT(List("a" -> PType.StructT(List("b" -> int, "c" -> int))))
    ) shouldBe "6308168488669934938"
  }

  test("should hash an object of an unknown type by its values, whatever its class") {
    val fields = List("a" -> 1, "b" -> "x")
    DuckDBHash.hash(ListMap.from(fields)) shouldBe
      DuckDBHash.hash(scala.collection.immutable.VectorMap.from(fields))
  }

end DuckDBHashTest
