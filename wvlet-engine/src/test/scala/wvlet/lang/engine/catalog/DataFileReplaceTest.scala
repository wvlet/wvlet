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

import wvlet.lang.engine.vector.*
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.ListOptions
import wvlet.uni.io.PermSet
import wvlet.uni.test.UniTest

/** A local file that is written again takes its new content only when all of it is there */
class DataFileReplaceTest extends UniTest:
  private val schema          = Schema(IndexedSeq(Field("id", PType.Int64)))
  private def batch(id: Long) = Batch(Array(Vec.fromValues(PType.Int64, Seq(id))), 1)

  test("should keep the old file and leave no other when the rows fail in the middle") {
    val dir = s"target/data-file-replace/${System.nanoTime()}"
    for ext <- Seq("csv", "jsonl", "parquet") do
      val path = s"${dir}/t.${ext}"
      DataFileWriter.write(path, schema, Seq(batch(1)))
      val old = FileSystem.readBytes(path).toSeq
      intercept[IllegalStateException] {
        DataFileWriter.write(
          path,
          schema,
          Iterator(2, 3).map(i =>
            if i == 3 then
              throw IllegalStateException("lost connection")
            else
              batch(i)
          )
        )
      }
      FileSystem.readBytes(path).toSeq shouldBe old
      DataFileWriter.write(path, schema, Seq(batch(4)))
      FileSystem.readBytes(path).toSeq == old shouldBe false
    FileSystem
      .list(IOPath.parse(dir), ListOptions.default.withIncludeHidden(true))
      .map(_.fileName)
      .sorted shouldBe Seq("t.csv", "t.jsonl", "t.parquet")
  }

  test("should keep the permissions of a file that is written again") {
    val path = s"target/data-file-replace/${System.nanoTime()}/t.csv"
    DataFileWriter.write(path, schema, Seq(batch(1)))
    if FileSystem.info(path).permissions.isEmpty then
      skip("This platform has no POSIX permissions")
    for mode <- Seq("rw-------", "rw-rw-r--") do
      FileSystem.setPermissions(path, PermSet(mode))
      DataFileWriter.write(path, schema, Seq(batch(2)))
      FileSystem.info(path).permissions shouldBe Some(PermSet(mode))
  }

  test("should write a file in a folder that takes no other file") {
    val dir  = s"target/data-file-replace/${System.nanoTime()}"
    val path = s"${dir}/t.csv"
    DataFileWriter.write(path, schema, Seq(batch(1)))
    if FileSystem.info(path).permissions.isEmpty then
      skip("This platform has no POSIX permissions")
    FileSystem.setPermissions(dir, PermSet("r-xr-xr-x"))
    try
      DataFileWriter.write(path, schema, Seq(batch(2)))
      FileSystem.readString(path) shouldBe "id\n2\n"
    finally
      FileSystem.setPermissions(dir, PermSet("rwxr-xr-x"))
  }

end DataFileReplaceTest
