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

import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import java.nio.file.StandardCopyOption

/**
  * The `folder_file_footer_cache` optimization: the files of a folder whose source doesn't cache
  * footers (a catalog table) still read their footers through [[ParquetFooterCache]]
  */
class FolderFileFooterCacheTest extends UniTest:
  private val dir = Paths.get("target/engine-test/folder-file-footers").toAbsolutePath
  Files.createDirectories(dir)

  private val files = Seq("a.parquet", "b.parquet").map { n =>
    val p = dir.resolve(n)
    Files.copy(Paths.get("spec/tpch/data/nation.parquet"), p, StandardCopyOption.REPLACE_EXISTING)
    p.toFile.setLastModified(System.currentTimeMillis() - 60000)
    p.toString
  }

  test("should open a folder's files through the footer cache") {
    ParquetFooterCache.clear()
    val source = ParquetSource("nation", dir.toString)
    source.folder.isDefined shouldBe true
    files.forall(ParquetFooterCache.contains) shouldBe true
    ParquetFooterCache.clear()
  }

  test("should parse a folder's files without the cache when off") {
    ParquetFooterCache.clear()
    val source = ParquetSource("nation", dir.toString)
    val ds     = ParquetSource.openDataset(dir.toString)
    try
      val folder = ParquetFolder.open(
        "nation",
        FolderListing(files.map(f => (f, Files.size(Paths.get(f)))).toIndexedSeq),
        ds,
        footerCache = false,
        source.schema,
        source.columnTypes,
        fileFooterCache = false
      )
      folder.isDefined shouldBe true
      files.exists(ParquetFooterCache.contains) shouldBe false
    finally
      ds.close()
    ParquetFooterCache.clear()
  }

end FolderFileFooterCacheTest
