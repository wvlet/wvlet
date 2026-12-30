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

  test("should ask for no session without a role") {
    FileCredentials.readOnly(
      LocationIdentity(),
      Principal("eva"),
      Seq("s3://lake/x"),
      S3Settings.default
    ) shouldBe Left(FileCredentials.NoRole)
  }

end FileCredentialsTest
