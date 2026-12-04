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
package wvlet.lang.runner.federation

import wvlet.lang.compiler.DBType
import wvlet.lang.model.DataType
import wvlet.uni.test.UniTest

class PinnedCopiesTest extends UniTest:
  private val types = Seq(DataType.LongType, DataType.DecimalType.of(10, 2))

  test("should create a typed table per dialect") {
    PinnedCopies.createTable(DBType.Trino, "s._wv_copy_x", types) shouldBe
      Some("create table s._wv_copy_x (c1 bigint, c2 decimal(10, 2))")
    PinnedCopies.createTable(
      DBType.Snowflake,
      "t",
      Seq(DataType.TimestampType(DataType.TimestampField.TIMESTAMP, withTimeZone = false))
    ) shouldBe Some("create table t (c1 timestamp_ntz(6))")
    PinnedCopies.createTable(DBType.DuckDB, "t", Seq(DataType.JsonType)) shouldBe None
  }

  test("should batch inserts by rows and by bytes") {
    val rows   = (1 to 25).map(i => IndexedSeq[Any](i.toLong, s"${i}.50"))
    val byRows = PinnedCopies.inserts(DBType.DuckDB, "t", types, rows, 10, 1 << 20).toList
    byRows.size shouldBe 3
    byRows.head shouldContain "insert into t select * from (values (cast(1 as bigint)"
    val byBytes = PinnedCopies.inserts(DBType.DuckDB, "t", types, rows, 10, 200).toList
    (byBytes.size > 3) shouldBe true
    byBytes.forall(_.length <= 200) shouldBe true
  }

  test("should take copies on DuckDB always and on Trino and Snowflake with a staging schema") {
    PinnedCopies.takesCopies(DBType.DuckDB) shouldBe true
    PinnedCopies.needsStagingSchema(DBType.DuckDB) shouldBe false
    PinnedCopies.needsStagingSchema(DBType.Trino) shouldBe true
    PinnedCopies.needsStagingSchema(DBType.Snowflake) shouldBe true
    PinnedCopies.takesCopies(DBType.Hive) shouldBe false
    PinnedCopies.tableName(Some("db.tmp"), "01ABC") shouldBe "db.tmp._wv_copy_01abc"
  }

end PinnedCopiesTest
