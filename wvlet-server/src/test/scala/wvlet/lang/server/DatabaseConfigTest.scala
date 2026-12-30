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
package wvlet.lang.server

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.remote.LocationIdentity
import wvlet.uni.test.UniTest

class DatabaseConfigTest extends UniTest:
  private def fileOf(entries: (String, String)*): String = entries
    .map((n, p) => s""""${n}": {"path": "${p}"}""")
    .mkString("""{"databases": {""", ", ", "}}")

  test("should read what it writes") {
    val role = LocationIdentity(Some("arn:aws:iam::123456789012:role/r"), Some("ext"))
    val dbs  = Seq(
      "sales" -> DatabaseEntry("s3://lake/sales", role),
      "large" -> DatabaseEntry("s3://lake/large", role, namesWrites = true),
      "staff" -> DatabaseEntry("/data/a \"b\"")
    )
    DatabaseConfig.parse(DatabaseConfig.render(dbs)).toSeq shouldBe dbs
    DatabaseConfig.parse(DatabaseConfig.render(Nil)).toSeq shouldBe Nil
    DatabaseConfig.parse("{}").toSeq shouldBe Nil
    DatabaseConfig.parse(fileOf("Sales" -> "s3://lake/sales/")).toSeq shouldBe
      Seq("sales" -> DatabaseEntry("s3://lake/sales"))
    // Off by default
    DatabaseEntry("s3://lake/sales").namesWrites shouldBe false
  }

  test("should refuse names and folders that can't be told apart") {
    for text <- Seq(
        fileOf("a.b"    -> "s3://lake/x"),
        fileOf("system" -> "s3://lake/x"),
        fileOf("gpu"    -> "s3://lake/x"),
        fileOf("a"      -> "x"),
        fileOf("a"      -> "s3://lake/x", "A" -> "s3://lake/y"),
        fileOf("a"      -> "s3://lake/x", "b" -> "s3://lake/x/"),
        fileOf("a"      -> "s3://lake/x", "b" -> "s3://lake/x/y"),
        fileOf("a"      -> "az://c/x", "b"    -> "azure://c/x/y"),
        fileOf("a"      -> "/data/x", "b"     -> "/data/z/../x/y"),
        """{"databases": {"a": {}}}""",
        """{"databases": {"a": {"path": "s3://lake/x", "role": "r"}}}""",
        """{"databases": {"a": {"path": "s3://lake/x", "externalId": "e"}}}""",
        """{"databases": {"a": {"path": "s3://lake/x", "profile": "p"}}}""",
        """{"databases": {"a": {"path": "s3://lake/x", "manyFiles": true}}}""",
        """{"databases": {"a": {"path": "s3://lake/x", "manyFiles": "yes",
          |"role": "arn:aws:iam::123456789012:role/r"}}}""".stripMargin,
        "{"
      )
    do
      intercept[WvletLangException](DatabaseConfig.parse(text)).statusCode shouldBe
        StatusCode.INVALID_ARGUMENT
    // A shared prefix isn't a folder
    DatabaseConfig.parse(fileOf("a" -> "s3://lake/x", "b" -> "s3://lake/xy")).size shouldBe 2
  }

end DatabaseConfigTest
