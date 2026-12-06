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

import wvlet.uni.test.UniTest

class FileRewriteGroupsTest extends UniTest:
  private def file(seq: Long, bytes: Long): (FileId, PartitionRow) =
    FileId(seq, 0, 0, 0) -> PartitionRow(DataFile(s"data/${seq}.parquet", 1, bytes), 1)

  private def seqs(groups: Seq[Seq[(FileId, PartitionRow)]]): Seq[Seq[Long]] = groups.map(
    _.map(_._1.seq)
  )

  private val tiered = RewriteOptions().withTiered(true)

  test("merge every small file in id order when untiered") {
    val files = Seq(file(1, 3200), file(2, 100), file(3, 100))
    seqs(FileRewrite.groups(files, RewriteOptions())) shouldBe Seq(Seq(1L, 2L, 3L))
  }

  test("leave an older file over twice the newer ones out of a tiered rewrite") {
    val files = Seq(file(1, 700), file(2, 100), file(3, 100), file(4, 100))
    seqs(FileRewrite.groups(files, tiered)) shouldBe Seq(Seq(2L, 3L, 4L))
  }

  test("take an older file up to twice the newer ones into a tiered rewrite") {
    val files = Seq(file(1, 800), file(2, 400), file(3, 100), file(4, 100))
    seqs(FileRewrite.groups(files, tiered)) shouldBe Seq(Seq(1L, 2L, 3L, 4L))
  }

  test("keep tiered groups to runs of consecutive files under the target size") {
    val files = Seq(
      file(1, 3000),
      file(2, 100),
      file(3, 100),
      file(4, 1000),
      file(5, 50),
      file(6, 50)
    )
    seqs(FileRewrite.groups(files, tiered)) shouldBe Seq(Seq(2L, 3L, 4L), Seq(5L, 6L))
    val capped = tiered.withTargetBytes(150)
    seqs(FileRewrite.groups(Seq(file(1, 100), file(2, 50), file(3, 50)), capped)) shouldBe
      Seq(Seq(2L, 3L))
  }

  test("fall back to merging everything when a tiered rewrite finds no group") {
    val files = Seq(file(1, 1000), file(2, 300), file(3, 100))
    seqs(FileRewrite.groups(files, tiered)) shouldBe Seq(Seq(1L, 2L, 3L))
  }

  test("rewrite each byte a few times and keep few small files over many appends") {
    // Single-file appends of 100 bytes, rewritten as a write does once more than the trigger
    var live    = Vector.empty[(FileId, PartitionRow)]
    var written = 0L
    var maxLive = 0
    val n       = 20000
    (1 to n).foreach { i =>
      live :+= file(i, 100)
      written += 100
      if live.size > RewriteOptions.DefaultTriggerFiles then
        FileRewrite
          .groups(live, tiered)
          .foreach { g =>
            val bytes  = g.map(_._2.file.bytes).sum
            val merged = file(g.last._1.seq, bytes)
            live = live.filterNot(g.contains).appended(merged).sortBy(_._1.seq)
            written += bytes
          }
      maxLive = maxLive max live.size
    }
    live.map(_._2.file.bytes).sum shouldBe n * 100L
    // Merging every small file each time writes about 300 times the appended bytes here
    (written <= n * 100L * 8) shouldBe true
    (maxLive <= RewriteOptions.DefaultTriggerFiles) shouldBe true
  }

end FileRewriteGroupsTest
