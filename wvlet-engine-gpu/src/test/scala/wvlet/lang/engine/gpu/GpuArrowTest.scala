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
package wvlet.lang.engine.gpu

import wvlet.uni.cloud.arrow.Arrow
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetReadOptions
import wvlet.uni.test.UniTest

/**
  * The Arrow streams of Parquet columns that the Arrow scan format loads, checked without a device
  */
class GpuArrowTest extends UniTest:
  private val dataDir = "spec/tpch/data"
  private val tables  = Seq(
    "customer",
    "lineitem",
    "nation",
    "orders",
    "part",
    "partsupp",
    "region",
    "supplier"
  )

  test("should stream every TPC-H column with the values Parquet holds") {
    tables.foreach { t =>
      val pf = Parquet.open(s"${dataDir}/${t}.parquet")
      try pf
          .schema
          .fields
          .foreach { f =>
            GpuArrow.arrowField(pf, f.name).isDefined shouldBe true
            val expected =
              pf.readBatches(
                  ParquetReadOptions.default.withColumns(f.name).withBinaryAsString(true)
                )
                .flatMap(b => (0 until b.numRows).map(b.columns(0).getValue))
                .toSeq
            val in = Arrow.openStream(GpuArrow.stream(pf, f.name, pf.rowGroups.indices))
            try
              val actual =
                in.readBatches().flatMap(b => (0 until b.numRows).map(b.columns(0).getValue)).toSeq
              in.sawEndOfStream shouldBe true
              (t, f.name, actual) shouldBe (t, f.name, expected)
            finally
              in.close()
          }
      finally pf.close()
    }
  }

  test("should stream only the given row groups") {
    val file = java.io.File.createTempFile("groups", ".parquet")
    try
      val conn = java.sql.DriverManager.getConnection("jdbc:duckdb:")
      try conn
          .createStatement()
          .execute(s"""copy (select i, 'v' || (i // 2048) as s from range(6144) t(i))
               |to '${file.getPath}' (format parquet, row_group_size 2048)""".stripMargin)
      finally conn.close()
      val pf = Parquet.open(file.getPath)
      try
        pf.numRowGroups shouldBe 3
        def values(stream: java.io.InputStream): Seq[Any] =
          val in = Arrow.openStream(stream)
          try in.readBatches().flatMap(b => (0 until b.numRows).map(b.columns(0).getValue)).toSeq
          finally in.close()
        values(GpuArrow.stream(pf, "i", IndexedSeq.empty)) shouldBe Nil
        values(GpuArrow.stream(pf, "i", IndexedSeq(1, 2))) shouldBe (2048L until 6144L)
        val (codes, dict) = GpuArrow.codeStream(pf, "s", IndexedSeq(1, 2))
        values(codes).map(c => dict.entries(c.asInstanceOf[Int])) shouldBe
          (2048 until 6144).map(i => s"v${i / 2048}")
      finally
        pf.close()
    finally
      file.delete()
    end try
  }

  test("should stream dictionary codes that index each row's string") {
    val pf = Parquet.open(s"${dataDir}/lineitem.parquet")
    try Seq("l_shipmode", "l_shipinstruct", "l_returnflag").foreach { name =>
        val groups = pf.rowGroups.indices
        GpuArrow.dictionaryStrings(pf, name, groups) shouldBe true
        val expected =
          pf.readBatches(ParquetReadOptions.default.withColumns(name).withBinaryAsString(true))
            .flatMap(b => (0 until b.numRows).map(b.columns(0).getValue))
            .toSeq
        val (stream, dict) = GpuArrow.codeStream(pf, name, groups)
        val in             = Arrow.openStream(stream)
        try
          val codes =
            in.readBatches().flatMap(b => (0 until b.numRows).map(b.columns(0).getValue)).toSeq
          (name, codes.map(c => dict.entries(c.asInstanceOf[Int]))) shouldBe (name, expected)
          (dict.entries.size < 10) shouldBe true
        finally
          in.close()
      }
    finally pf.close()
  }

  test("should give NULL rows a code outside the dictionary, also counted from its end") {
    val file = java.io.File.createTempFile("nulls", ".parquet")
    try
      val conn = java.sql.DriverManager.getConnection("jdbc:duckdb:")
      try conn
          .createStatement()
          .execute(
            s"""copy (select case when i % 3 > 0 then 'v' || (i % 3) end as s from range(3000) t(i))
               |to '${file.getPath}' (format parquet)""".stripMargin
          )
      finally conn.close()
      val pf = Parquet.open(file.getPath)
      try
        GpuArrow.dictionaryStrings(pf, "s", pf.rowGroups.indices) shouldBe true
        val (stream, dict) = GpuArrow.codeStream(pf, "s", pf.rowGroups.indices)
        val in             = Arrow.openStream(stream)
        try
          val codes =
            in.readBatches()
              .flatMap(b =>
                (0 until b.numRows).map(b.columns(0).getValue.andThen(_.asInstanceOf[Int]))
              )
              .toSeq
          dict.entries.size shouldBe 2
          val size    = dict.entries.size
          val outside = codes.filter(c => c >= size || c.toLong + size < 0)
          outside.size shouldBe 1000
        finally
          in.close()
      finally
        pf.close()
    finally
      file.delete()
    end try
  }

  test("should parse the scan format names") {
    GpuScanFormat.parse("arrow") shouldBe GpuScanFormat.Arrow
    GpuScanFormat.parse(" Parquet ") shouldBe GpuScanFormat.Parquet
    intercept[Exception](GpuScanFormat.parse("orc"))
  }

end GpuArrowTest
