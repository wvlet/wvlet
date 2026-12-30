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

import wvlet.lang.access.Principal
import wvlet.lang.compiler.remote.LocationIdentity
import wvlet.lang.engine.catalog.lstore.WritePrefixes
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

class FileCredentialsTest extends UniTest:
  private val role = "arn:aws:iam::123456789012:role/clients"

  private def policyOf(files: String*): Either[String, String] = FileCredentials.policyOf(
    role,
    files
  )

  test("should name each object") {
    policyOf("s3://lake/a/x.parquet", "s3://lake/a/$y", "s3://lake/a/x.parquet") shouldBe
      Right(
        """{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],""" +
          """"Resource":["arn:aws:s3:::lake/a/x.parquet","arn:aws:s3:::lake/a/${$}y"]},""" +
          """{"Effect":"Allow","Action":["kms:Decrypt"],"Resource":"*","Condition":""" +
          """{"StringLike":{"kms:ViaService":"s3.*.amazonaws.com*"}}}]}"""
      )
    FileCredentials
      .policyOf(role.replace("arn:aws:", "arn:aws-cn:"), Seq("s3://lake/x"))
      .toOption
      .get shouldContain "arn:aws-cn:s3:::lake/x"
  }

  test("should have no policy that is wider than the files, and say why") {
    for files <- Seq(
        Seq.empty,
        Seq("file:///data/x"),
        Seq("s3://lake/x", "file:///data/x"),
        Seq("gs://lake/x"),
        Seq("az://lake/x")
      )
    do
      policyOf(files*) shouldBe Left("its files aren't on S3")
    for key <- Seq("a*", "b?") do
      policyOf(s"s3://lake/${key}/x").left.toOption.get shouldContain "has * or ?"
    policyOf((1 to 100).map(i => s"s3://lake/${i}.parquet")*).left.toOption.get shouldContain
      "rewrite_files"
  }

  test("should name the writes of files that are too many, when nothing else is under them") {
    val storage                          = MemoryLogStorage()
    val writes                           = WritePrefixes("s3://lake/db", storage)
    def file(write: Int, n: Int): String =
      f"data/1.0.0/01kdq7r9t3v5w7x9y1z3a5b7${write}%02d-${n}-0.parquet"
    def put(files: Seq[String]): Seq[String] =
      files.foreach(storage.put(_, Array[Byte](1)))
      files.map(f => s"s3://lake/db/${f}")
    def policy(files: Seq[String]) = FileCredentials.policyOf(role, files, Some(writes))
    val big                        = put((1 to 50).map(file(1, _)))
    val one                        = put(Seq(file(2, 0)))
    val p                          = policy(big ++ one).toOption.get
    p shouldContain """["arn:aws:s3:::lake/db/data/1.0.0/01kdq7r9t3v5w7x9y1z3a5b702-0-0.parquet","""
    p shouldContain """"arn:aws:s3:::lake/db/data/1.0.0/01kdq7r9t3v5w7x9y1z3a5b701-*"]"""
    // Files that fit are named, as without this
    policy(one) shouldBe FileCredentials.policyOf(role, one)
    policy(big.take(3)) shouldBe FileCredentials.policyOf(role, big.take(3))
    // The table doesn't have all files of the write, and those that it has are too many
    policy(big.drop(1)).left.toOption.get shouldContain "save to"
    // One such write is named by its files while they fit
    val few = put((1 to 3).map(file(3, _)))
    policy(big ++ few.drop(1)).toOption.get shouldNotContain "b703-*"
    // Too many writes
    policy((10 to 60).flatMap(w => put(Seq(file(w, 0), file(w, 1)))))
      .left
      .toOption
      .get shouldContain "save to"
  }

  test("should ask for no session without a role") {
    FileCredentials.readOnly(
      LocationIdentity(),
      Principal("eva"),
      Seq("s3://lake/x"),
      S3Settings.default
    ) shouldBe Left(FileCredentials.NoRole)
  }

end FileCredentialsTest
