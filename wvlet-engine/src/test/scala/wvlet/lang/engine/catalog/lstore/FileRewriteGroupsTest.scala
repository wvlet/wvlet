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

  test("merge only the newest run, so no unmerged file sits between merged ones") {
    val files = Seq(file(1, 500), file(2, 400), file(3, 100), file(4, 20), file(5, 20))
    seqs(FileRewrite.groups(files, tiered)) shouldBe Seq(Seq(4L, 5L))
  }

  test("always take the newest two files, within the target size") {
    val files = Seq(file(1, 3000), file(2, 100), file(3, 50), file(4, 1000))
    seqs(FileRewrite.groups(files, tiered)) shouldBe Seq(Seq(2L, 3L, 4L))
    val capped = tiered.withTargetBytes(150)
    seqs(FileRewrite.groups(Seq(file(1, 100), file(2, 50), file(3, 50)), capped)) shouldBe
      Seq(Seq(2L, 3L))
  }

  test("fall back to untiered groups when the newest two files exceed the target size") {
    val files = Seq(file(1, 50), file(2, 50), file(3, 100), file(4, 100))
    seqs(FileRewrite.groups(files, tiered.withTargetBytes(150))) shouldBe Seq(Seq(1L, 2L))
  }

  // Bytes written over appends of the given sizes, rewritten as a write does once there are more
  // small files than the trigger, with the most live files seen after a rewrite
  private def simulate(sizes: Seq[Long]): (Long, Int) =
    var live                   = Vector.empty[(FileId, PartitionRow)]
    var seq                    = 0L
    var written                = 0L
    var maxLive                = 0
    def add(bytes: Long): Unit =
      seq += 1
      live :+= file(seq, bytes)
      written += bytes
    sizes.foreach { b =>
      add(b)
      if live.size > RewriteOptions.DefaultTriggerFiles then
        FileRewrite
          .groups(live, tiered)
          .foreach { g =>
            live = live.filterNot(g.contains)
            add(g.map(_._2.file.bytes).sum)
          }
      maxLive = maxLive max live.size
    }
    live.map(_._2.file.bytes).sum shouldBe sizes.sum
    (written, maxLive)

  test("rewrite each byte a few times and keep few small files over many appends") {
    val rnd = scala.util.Random(7)
    Seq(
      Seq.fill(20000)(100L),
      Seq.fill(10000)(50L + rnd.nextInt(5000)),
      (1 to 10000).map(i =>
        if i % 3 == 0 then
          20000L
        else
          100L
      )
    ).foreach { sizes =>
      val (written, maxLive) = simulate(sizes)
      // Merging every small file each time writes about 150 to 300 times the appended bytes here
      (written <= sizes.sum * 8) shouldBe true
      (maxLive <= RewriteOptions.DefaultTriggerFiles) shouldBe true
    }
  }

end FileRewriteGroupsTest
