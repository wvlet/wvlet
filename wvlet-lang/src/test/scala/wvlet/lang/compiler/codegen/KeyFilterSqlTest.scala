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

import wvlet.lang.compiler.DBType
import wvlet.uni.test.UniTest

/** The conditions remote parts add for the build keys of engine hash joins, per dialect */
class KeyFilterSqlTest extends UniTest:
  import KeyFilterSQL.KeyType

  private val dialects = List(DBType.DuckDB, DBType.Trino, DBType.Snowflake)

  test("should list integer keys in each dialect") {
    dialects.foreach { d =>
      KeyFilterSQL.condition("k", KeyType.Integer, 1, 9, Some(Seq(1L, 5L, 9L)), d) shouldBe
        Some("\"k\" in (1, 5, 9)")
    }
  }

  test("should list date keys as date literals in each dialect") {
    dialects.foreach { d =>
      // 9204 is 1995-03-15; 11016 is 2000-02-29
      KeyFilterSQL.condition(
        "o_orderdate",
        KeyType.Date,
        9204,
        11016,
        Some(Seq(9204L, 11016L)),
        d
      ) shouldBe Some("\"o_orderdate\" in (date '1995-03-15', date '2000-02-29')")
    }
  }

  test("should use a range for consecutive keys or when only the range is known") {
    dialects.foreach { d =>
      KeyFilterSQL.condition("k", KeyType.Integer, 3, 5, Some(Seq(3L, 4L, 5L)), d) shouldBe
        Some("\"k\" between 3 and 5")
      KeyFilterSQL.condition("k", KeyType.Integer, -20, 4000000000L, None, d) shouldBe
        Some("\"k\" between -20 and 4000000000")
      KeyFilterSQL.condition("d", KeyType.Date, 0, 1, None, d) shouldBe
        Some("\"d\" between date '1970-01-01' and date '1970-01-02'")
    }
  }

  test("should quote column names and spell the smallest bigint without overflow") {
    KeyFilterSQL.condition("my\"k", KeyType.Integer, Long.MinValue, 0, None, DBType.Trino) shouldBe
      Some("\"my\"\"k\" between (-9223372036854775807 - 1) and 0")
  }

  test("should add no condition for a dialect without generation tests") {
    KeyFilterSQL.condition("k", KeyType.Integer, 1, 2, None, DBType.Hive) shouldBe None
  }

  test("should list string keys as quoted literals in each dialect") {
    dialects.foreach { d =>
      KeyFilterSQL.stringCondition("user_id", Seq("a", "b c"), d) shouldBe
        Some("\"user_id\" in ('a', 'b c')")
    }
  }

  test("should double single quotes in string keys in each dialect") {
    dialects.foreach { d =>
      KeyFilterSQL.stringCondition("k", Seq("it's", "''"), d) shouldBe
        Some("\"k\" in ('it''s', '''''')")
    }
  }

  test("should double backslashes in string keys only for Snowflake") {
    // Snowflake reads backslash escapes in single-quoted strings; DuckDB and Trino don't
    KeyFilterSQL.stringCondition("k", Seq("a\\b", "\\'"), DBType.Snowflake) shouldBe
      Some("\"k\" in ('a\\\\b', '\\\\''')")
    List(DBType.DuckDB, DBType.Trino).foreach { d =>
      KeyFilterSQL.stringCondition("k", Seq("a\\b", "\\'"), d) shouldBe
        Some("\"k\" in ('a\\b', '\\''')")
    }
  }

  test("should keep non-ASCII and control characters in string keys") {
    dialects.foreach { d =>
      KeyFilterSQL.stringCondition("k", Seq("東京", "café", "😀", "a\nb\tc"), d) shouldBe
        Some("\"k\" in ('東京', 'café', '😀', 'a\nb\tc')")
    }
  }

  test("should add no string condition for no keys, NUL, lone surrogates, or other dialects") {
    KeyFilterSQL.stringCondition("k", Nil, DBType.DuckDB) shouldBe None
    KeyFilterSQL.stringCondition("k", Seq("a", "b\u0000"), DBType.Trino) shouldBe None
    KeyFilterSQL.stringCondition("k", Seq("\ud83d"), DBType.Snowflake) shouldBe None
    KeyFilterSQL.stringCondition("k", Seq("\ude00x"), DBType.DuckDB) shouldBe None
    KeyFilterSQL.stringCondition("k", Seq("a"), DBType.Hive) shouldBe None
  }

  test("should print days before and after the epoch") {
    KeyFilterSQL.isoDate(-1) shouldBe "1969-12-31"
    KeyFilterSQL.isoDate(-719528) shouldBe "0000-01-01"
    KeyFilterSQL.isoDate(10957) shouldBe "2000-01-01"
    KeyFilterSQL.isoDate(2932896) shouldBe "9999-12-31"
  }

end KeyFilterSqlTest
