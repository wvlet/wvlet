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

import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.lang.lstore.ObjectLogStorage
import wvlet.uni.cloud.storage.ObjectInfo
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

/**
  * Reports the heap an expiry pass holds after it listed `data/`, on an object store whose listing
  * has many data files that an earlier pass checked. Runs only with the marker file
  * `target/expiry-listing-bench`, which holds the numbers of files, comma separated. Writes
  * `target/expiry-listing-bench.txt`
  */
class ExpiryListingBenchTest extends UniTest:
  private val marker = IOPath.parse("target/expiry-listing-bench")

  private def usedAfterGc(): Long =
    (0 until 3).foreach { _ =>
      System.gc()
      Thread.sleep(100)
    }
    val r = Runtime.getRuntime
    r.totalMemory() - r.freeMemory()

  private def heldMb(files: Int): Double =
    @volatile
    var listed = false
    var held   = -1L
    val base   = ObjectUri.parse("s3://bucket/db")
    val store  =
      new MemoryObjectStore(beforeRequest =
        (name, uri) =>
          if listed && held < 0 && name != "list" then
            held = usedAfterGc()
      ):
        override def list(uri: ObjectUri, recursive: Boolean): Seq[ObjectInfo] =
          if uri.key.endsWith("/data/") then
            val all =
              Vector.tabulate(files) { i =>
                ObjectInfo(
                  uri.copy(key =
                    f"db/data/${i % 100}%d.0/01mamd8vkt11f6hce4mc${i}%010d-1-0.parquet"
                  ),
                  1L << 20,
                  lastModified = Some("Thu, 01 Oct 2026 00:00:00 GMT")
                )
              }
            listed = true
            all
          else
            super.list(uri, recursive)
    val storage = new ObjectLogStorage(store, base, LogCatalog.parallelCalls)
    val catalog = LogCatalog.create(storage)
    catalog.commit(Seq(CreateTable("t", Seq(ColumnDef("k", "long")))))
    val now = System.currentTimeMillis()
    PassRecord.write(
      storage,
      PassRecord(now - CatalogOrphans.DefaultGraceMillis, now, Set(catalog.branchId), Set.empty)
    )
    listed = false
    val before = usedAfterGc()
    catalog.expire(None, now)
    (held >= 0) shouldBe true
    (held - before) / 1e6
  end heldMb

  test("should report the heap a pass holds after listing the data files") {
    if !FileSystem.exists(marker) then
      skip("Create target/expiry-listing-bench to run")
    heldMb(1000)
    val lines = FileSystem
      .readString(marker)
      .trim
      .split(",")
      .map(n => f"${n.trim.toInt}%8d data files: ${heldMb(n.trim.toInt)}%8.1f MB held")
    FileSystem.writeString(
      IOPath.parse("target/expiry-listing-bench.txt"),
      lines.mkString("", "\n", "\n")
    )
    info(lines.mkString("\n"))
  }

end ExpiryListingBenchTest
