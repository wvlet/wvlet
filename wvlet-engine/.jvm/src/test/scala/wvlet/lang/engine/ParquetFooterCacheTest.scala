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
package wvlet.lang.engine

import wvlet.lang.compiler.*
import wvlet.lang.engine.catalog.*
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.nio.file.StandardCopyOption

/**
  * The `parquet_footer_cache` optimization: a parsed footer is reused while the file's size and
  * last-modified time stay the same, a changed or just-written file is parsed again, and with the
  * optimization off every open parses the footer as before. Distinct-count estimates are cached per
  * file version the same way, with or without the optimization
  */
class ParquetFooterCacheTest extends UniTest:
  private val dir = Paths.get("target/engine-test/footer-cache").toAbsolutePath
  Files.createDirectories(dir)

  private val nation = Paths.get("spec/tpch/data/nation.parquet")
  private val region = Paths.get("spec/tpch/data/region.parquet")

  private val minuteAgo = System.currentTimeMillis() - 60000

  /** A copy of `from` at `name`, last modified at `mtime` (None: just now) */
  private def copy(from: Path, name: String, mtime: Option[Long] = Some(minuteAgo)): String =
    val p = dir.resolve(name)
    Files.copy(from, p, StandardCopyOption.REPLACE_EXISTING)
    mtime.foreach(t => p.toFile.setLastModified(t))
    p.toString

  private def open(path: String): ParquetFooterCache.Opened =
    val o = ParquetFooterCache.open(path)
    o.file.close()
    o

  test("should reuse the parsed footer and statistics of an unchanged file") {
    val path  = copy(nation, "hit.parquet")
    val first = open(path)
    first.hit shouldBe false
    ParquetFooterCache.contains(path) shouldBe true
    val stats = first.columnStatistics

    val second = open(path)
    second.hit shouldBe true
    second.file.metadata shouldBeTheSameInstanceAs first.file.metadata
    second.columnStatistics shouldBeTheSameInstanceAs stats
    second.file.numRows shouldBe 25L
  }

  test("should count the column chunks of kept footers and evict the least recent over a limit") {
    ParquetFooterCache.clear()
    val path = copy(nation, "chunks.parquet")
    val f    = open(path).file
    ParquetFooterCache.keptChunks shouldBe f.rowGroups.map(_.columns.size.toLong).sum
    ParquetFooterCache.clear()
    def entry(chunks: Long) = ParquetFooterCache.Entry(1L, 1L, f.metadata, chunks)
    ParquetFooterCache.keep("a", entry(3), maxChunks = 5)
    ParquetFooterCache.keep("b", entry(3), maxChunks = 5)
    ParquetFooterCache.contains("a") shouldBe false
    ParquetFooterCache.contains("b") shouldBe true
    ParquetFooterCache.keptChunks shouldBe 3L
    // A footer over the limit alone is still kept
    ParquetFooterCache.keep("c", entry(9), maxChunks = 5)
    ParquetFooterCache.contains("c") shouldBe true
    ParquetFooterCache.keptChunks shouldBe 9L
    ParquetFooterCache.clear()
  }

  test("should bound by files alone without parquet_footer_cache_chunks") {
    ParquetFooterCache.limits(byChunks = true) shouldBe
      (ParquetFooterCache.MaxEntries, ParquetFooterCache.MaxChunks)
    ParquetFooterCache.limits(byChunks = false) shouldBe
      (ParquetFooterCache.MaxEntriesWithoutChunks, Long.MaxValue)
  }

  test("should keep a folder's schema until one of its files changes") {
    val folder = dir.resolve("schema-folder")
    Files.createDirectories(folder)
    val a = folder.resolve("a.parquet")
    Files.copy(nation, a, StandardCopyOption.REPLACE_EXISTING)
    a.toFile.setLastModified(minuteAgo)
    val b = folder.resolve("b.parquet")
    Files.copy(nation, b, StandardCopyOption.REPLACE_EXISTING)
    b.toFile.setLastModified(minuteAgo)
    var reads                      = 0
    def schemaOf(enabled: Boolean) =
      val ds = ParquetSource.openDataset(folder.toString)
      try
        ParquetFooterCache.datasetSchema(ds, enabled) {
          reads += 1
          ds.schema
        }
      finally ds.close()
    ParquetFooterCache.clear()
    val first = schemaOf(enabled = true)
    schemaOf(enabled = true) shouldBe first
    reads shouldBe 1
    schemaOf(enabled = false)
    reads shouldBe 2
    b.toFile.setLastModified(minuteAgo - 60000)
    schemaOf(enabled = true) shouldBe first
    reads shouldBe 3
    // Written just now: read again each time
    b.toFile.setLastModified(System.currentTimeMillis())
    schemaOf(enabled = true)
    schemaOf(enabled = true)
    reads shouldBe 5
    ParquetFooterCache.clear()
  }

  test("should parse again when the file size changes") {
    val path = copy(nation, "size.parquet")
    open(path).hit shouldBe false
    copy(region, "size.parquet")
    val o = open(path)
    o.hit shouldBe false
    o.file.numRows shouldBe 5L
    open(path).hit shouldBe true
  }

  test("should parse again when the last-modified time changes") {
    val path = copy(nation, "mtime.parquet")
    open(path).hit shouldBe false
    Paths.get(path).toFile.setLastModified(minuteAgo - 60000)
    open(path).hit shouldBe false
    open(path).hit shouldBe true
  }

  test("should not cache the footer of a file modified within the last seconds") {
    val path = copy(nation, "recent.parquet", mtime = None)
    open(path).hit shouldBe false
    ParquetFooterCache.contains(path) shouldBe false
    open(path).hit shouldBe false
  }

  test("should not cache the footer of a symbolic link, whose stat is the link's own") {
    val target = copy(nation, "link-target.parquet")
    val link   = dir.resolve("link.parquet")
    Files.deleteIfExists(link)
    Files.createSymbolicLink(link, Paths.get(target))
    open(link.toString).file.numRows shouldBe 25L
    ParquetFooterCache.contains(link.toString) shouldBe false
  }

  test("should not cache footers without the flag") {
    val path = copy(nation, "off.parquet")
    val src  = ParquetSource("off", path)
    src.schema.fields.size shouldBe 4
    src.estimatedRows shouldBe Some(25L)
    src.scan(ScanSpec()).map(_.size).sum shouldBe 25
    ParquetFooterCache.contains(path) shouldBe false
  }

  test("should cache footers when the source and scans have the flag") {
    val path = copy(nation, "on.parquet")
    val src  = ParquetSource("on", path, footerCache = true)
    src.schema.fields.size shouldBe 4
    ParquetFooterCache.contains(path) shouldBe true
    src.scan(ScanSpec(footerCache = true)).map(_.size).sum shouldBe 25
  }

  private def versionOf(path: String): Option[(Long, Long)] = ParquetFooterCache.fileVersion(path)

  test("should reuse a distinct-count estimate of an unchanged file") {
    val path = copy(nation, "distinct-hit.parquet")
    ParquetSource("d", path).estimatedDistinct("n_name") shouldBe Some(25.0)
    ParquetSource.cachedDistinctVersion(path, "n_name") shouldBe versionOf(path)
    ParquetSource("d", path).estimatedDistinct("n_name") shouldBe Some(25.0)
  }

  test("should estimate distinct counts again when the file size changes") {
    val path = copy(nation, "distinct-size.parquet")
    ParquetSource("d", path).estimatedDistinct("n_name") shouldBe Some(25.0)
    copy(region, "distinct-size.parquet")
    // region.parquet has no n_name column
    ParquetSource("d", path).estimatedDistinct("n_name") shouldBe None
    ParquetSource.cachedDistinctVersion(path, "n_name") shouldBe versionOf(path)
  }

  test("should estimate distinct counts again when the last-modified time changes") {
    val path = copy(nation, "distinct-mtime.parquet")
    ParquetSource("d", path).estimatedDistinct("n_name") shouldBe Some(25.0)
    val before = ParquetSource.cachedDistinctVersion(path, "n_name")
    Paths.get(path).toFile.setLastModified(minuteAgo - 60000)
    ParquetSource("d", path).estimatedDistinct("n_name") shouldBe Some(25.0)
    val after = ParquetSource.cachedDistinctVersion(path, "n_name")
    after shouldBe versionOf(path)
    (after == before) shouldBe false
  }

  test("should read the file version once per source for repeated estimates") {
    // Join ordering asks a source for estimates thousands of times per query
    val path = copy(nation, "distinct-memo.parquet")
    val src  = ParquetSource("d", path)
    val t0   = System.nanoTime()
    src.estimatedDistinct("n_name") shouldBe Some(25.0)
    val before = ParquetSource.cachedDistinctVersion(path, "n_name")
    Paths.get(path).toFile.setLastModified(minuteAgo - 60000)
    // The source still uses the version it read; a new source (the next query) reads it again
    src.estimatedDistinct("n_name") shouldBe Some(25.0)
    // On a slow runner the source may already have read the version again
    if System.nanoTime() - t0 < ParquetSource.VersionRecheckNanos / 2 then
      ParquetSource.cachedDistinctVersion(path, "n_name") shouldBe before
    ParquetSource("d", path).estimatedDistinct("n_name") shouldBe Some(25.0)
    ParquetSource.cachedDistinctVersion(path, "n_name") shouldBe versionOf(path)
  }

  test("should not cache distinct-count estimates of a just-written file or a symbolic link") {
    val recent = copy(nation, "distinct-recent.parquet", mtime = None)
    ParquetSource("d", recent).estimatedDistinct("n_name") shouldBe Some(25.0)
    ParquetSource.cachedDistinctVersion(recent, "n_name") shouldBe None

    val target = copy(nation, "distinct-link-target.parquet")
    val link   = dir.resolve("distinct-link.parquet")
    Files.deleteIfExists(link)
    Files.createSymbolicLink(link, Paths.get(target))
    ParquetSource("d", link.toString).estimatedDistinct("n_name") shouldBe Some(25.0)
    ParquetSource.cachedDistinctVersion(link.toString, "n_name") shouldBe None
  }

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def queryOf(e: ExecutionPlan): Option[Relation] =
    e match
      case ExecuteQuery(q: Relation) =>
        Some(q)
      case ExecuteTasks(ts) =>
        ts.iterator.flatMap(queryOf).nextOption()
      case _ =>
        None

  private def count(engine: WvletEngine, path: String): Any =
    val unit           = CompilationUnit.fromWvletString(s"from '${path}'\nagg _.count")
    val r              = compiler.compileSingleUnit(unit)
    given ctx: Context = r.context
    engine.execute(queryOf(unit.executionPlan).get).rows.next().head

  test("should follow the engine's parquet_footer_cache toggle") {
    val on = copy(nation, "engine-on.parquet")
    String.valueOf(count(WvletEngine(), on)) shouldBe "25"
    ParquetFooterCache.contains(on) shouldBe true

    val off       = copy(nation, "engine-off.parquet")
    val engineOff = WvletEngine(optimizer =
      OptimizerOptions().withDisabled(Optimization.ParquetFooterCache)
    )
    String.valueOf(count(engineOff, off)) shouldBe "25"
    ParquetFooterCache.contains(off) shouldBe false
  }

end ParquetFooterCacheTest
