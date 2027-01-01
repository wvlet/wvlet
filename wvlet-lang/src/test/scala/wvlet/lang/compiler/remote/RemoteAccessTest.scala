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
package wvlet.lang.compiler.remote

import wvlet.lang.api.StatusCode
import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

class RemoteAccessTest extends UniTest:
  private def fails(code: StatusCode)(body: => Any): WvletLangException =
    val e = intercept[WvletLangException](body)
    e.statusCode shouldBe code
    e

  private def withPolicy[A](p: RemoteAccessPolicy)(body: => A): A =
    val prev = RemoteAccess.policy
    RemoteAccess.setProcessPolicy(p)
    try body
    finally RemoteAccess.setProcessPolicy(prev)

  private val policy = RemoteAccessPolicy.allowPrefixes(
    Seq("https://data.example.com/public/", "s3://bucket/sales/", "http://localhost:9000/")
  )

  for path <- Seq(
      "https://data.example.com/public/x.parquet",
      "HTTPS://DATA.example.com:443/public/a/b.parquet",
      "https://data.example.com/public/caf%C3%A9.parquet",
      "s3://bucket/sales/2026/x.parquet",
      "s3://bucket/sales/a..b/x.parquet",
      "http://localhost:9000/x.parquet"
    )
  do
    test(s"should allow ${path}") {
      withPolicy(policy) {
        RemoteAccess.check(path)
      }
    }

  for path <- Seq(
      "https://data.example.com/private/x.parquet",
      "https://data.example.com/publicity/x.parquet",
      "https://data.example.com/public",
      "https://data.example.com/PUBLIC/x.parquet",
      "https://data.example.com:8443/public/x.parquet",
      "http://data.example.com/public/x.parquet",
      "https://data.example.com.evil.com/public/x.parquet",
      "https://data.example.com./public/x.parquet",
      "https://evil.com/public/x.parquet",
      "s3://bucket/sales-private/x.parquet",
      "s3://bucket/Sales/x.parquet",
      "s3://Bucket/sales/x.parquet",
      "s3://bucket2/sales/x.parquet",
      "s3a://bucket/sales/x.parquet",
      "gs://bucket/sales/x.parquet",
      "http://localhost:9001/x.parquet",
      "http://127.0.0.1:9000/x.parquet",
      "http://169.254.169.254/latest/meta-data/x.parquet"
    )
  do
    test(s"should deny ${path}") {
      withPolicy(policy) {
        fails(StatusCode.PERMISSION_DENIED)(RemoteAccess.check(path))
        fails(StatusCode.PERMISSION_DENIED)(RemoteAccess.checkReference(path))
      }
    }

  for path <- Seq(
      "https://data.example.com/public/../private/x.parquet",
      "https://data.example.com/public/%2e%2e/private/x.parquet",
      "https://data.example.com/public/.%2E/private/x.parquet",
      "https://data.example.com/public/%252e%252e/private/x.parquet",
      "https://data.example.com/public/%25252e./private/x.parquet",
      "https://data.example.com/public/..%2fprivate/x.parquet",
      "https://data.example.com/public/..;a=b/private/x.parquet",
      "https://data.example.com/public/x%2fy.parquet",
      "https://data.example.com/public/x%5cy.parquet",
      "https://data.example.com/public/x\\..\\y.parquet",
      "https://data.example.com/public/./x.parquet",
      "https://data.example.com/public/a b.parquet",
      "https://data.example.com/public/a\nb.parquet",
      "https://data.example.com/public/a%00.parquet",
      "https://data.example.com/public/é.parquet",
      "https://data.example.com/public/x.parquet?X-Amz-Signature=secret",
      "https://data.example.com/public/x.parquet#secret",
      "https://user:secret@data.example.com/public/x.parquet",
      "https://data.example.com@evil.com/public/x.parquet",
      "https://data.example.com\\@evil.com/public/x.parquet",
      "https://data.example.com:99999/public/x.parquet",
      "https://data.example.com:+443/public/x.parquet",
      "https://data.example.com:/public/x.parquet",
      "https:///public/x.parquet",
      "https://[::1/x.parquet",
      "s3://bucket/sales/../hr/x.parquet",
      "s3://bucket/sales/%2e%2e/hr/x.parquet",
      "s3:///sales/x.parquet",
      "s3://evil.com:80/sales/x.parquet",
      "s3://key:secret@bucket/sales/x.parquet",
      "://x.parquet"
    )
  do
    test(s"should reject ${path.replace("\n", "\\n")}") {
      Seq(policy, RemoteAccessPolicy.Open).foreach { p =>
        withPolicy(p) {
          val e = fails(StatusCode.INVALID_ARGUMENT)(RemoteAccess.check(path))
          e.getMessage.contains("secret") shouldBe false
        }
      }
    }

  end for

  test("should allow nothing remote without prefixes") {
    withPolicy(RemoteAccessPolicy.allowPrefixes(Nil)) {
      Seq("https://a.com/x.parquet", "s3://b/x.parquet").foreach { p =>
        fails(StatusCode.PERMISSION_DENIED)(RemoteAccess.checkReference(p))
      }
      fails(StatusCode.INVALID_ARGUMENT)(RemoteAccess.checkReference("file:///x.parquet"))
      RemoteAccess.checkReference("data/x.parquet")
    }
  }

  test("should let no SQL engine open a location with an identity") {
    val p = RemoteAccessPolicy.allowPrefixes(
      Nil,
      Map("eu" -> "s3://lake/eu/", "us" -> "s3://lake/us/"),
      Map("eu" -> LocationIdentity(role = Some("arn:aws:iam::123456789012:role/r")))
    )
    withPolicy(p) {
      RemoteAccess.checkOpenedByEngine("s3://lake/us/x.parquet")
      RemoteAccess.checkReference("s3://lake/eu/x.parquet")
      fails(StatusCode.PERMISSION_DENIED)(
        RemoteAccess.checkOpenedByEngine("s3://lake/eu/x.parquet")
      )
    }
  }

  test("should allow https and s3, and plain http only on this machine, by default") {
    withPolicy(RemoteAccessPolicy.Open) {
      Seq(
        "https://a.com/x.parquet",
        "s3://b/x.parquet",
        "http://localhost/x.parquet",
        "http://127.0.0.1:8080/x.parquet",
        "http://[::1]:8080/x.parquet"
      ).foreach(RemoteAccess.check)
      fails(StatusCode.PERMISSION_DENIED)(RemoteAccess.check("http://a.com/x.parquet"))
      fails(StatusCode.PERMISSION_DENIED)(RemoteAccess.check("http://localhost.a.com/x.parquet"))
      // Another engine decides what it reads
      RemoteAccess.checkReference("http://a.com/x.parquet?sig=1")
    }
  }

  for p <- Seq(
      "s3://bucket/sales",
      "https://a.com/x.parquet",
      "http://a.com/",
      "https://a.com/?q=secret",
      "https://u:secret@a.com/",
      "https://a.com/a/../",
      "s3://bucket/*/",
      "/local/path/",
      "*"
    )
  do
    test(s"should reject the prefix ${p}") {
      val e = fails(StatusCode.INVALID_ARGUMENT)(RemoteAccessPolicy.allowPrefixes(Seq(p)))
      e.getMessage.contains("secret") shouldBe false
    }

  test("should take a host or a bucket as a prefix") {
    withPolicy(RemoteAccessPolicy.allowPrefixes(Seq("https://a.com", "s3://b"))) {
      RemoteAccess.check("https://a.com/x.parquet")
      RemoteAccess.check("s3://b/x.parquet")
      fails(StatusCode.PERMISSION_DENIED)(RemoteAccess.check("https://a.com.b.com/x.parquet"))
      fails(StatusCode.PERMISSION_DENIED)(RemoteAccess.check("s3://bb/x.parquet"))
    }
  }

  private val base = RemoteLocation.parse("https://a.com/d/x.parquet")

  test("should resolve redirects") {
    base.redirectTo("https://b.com/y?sig=secret").url shouldBe "https://b.com/y?sig=secret"
    base.redirectTo("https://b.com/y?sig=secret").toString shouldBe "https://b.com/y"
    base.redirectTo("//b.com/y").url shouldBe "https://b.com/y"
    base.redirectTo("/y?a=b://c").url shouldBe "https://a.com/y?a=b://c"
    base.redirectTo("y.parquet").url shouldBe "https://a.com/d/y.parquet"
    RemoteLocation.parse("http://localhost:9000/x").redirectTo("/y").url shouldBe
      "http://localhost:9000/y"
  }

  test("should not follow a redirect away from http(s), or to an unclear location") {
    Seq(
      "http://a.com/y"     -> StatusCode.PERMISSION_DENIED,
      "http://localhost/y" -> StatusCode.PERMISSION_DENIED,
      "s3://b/y"           -> StatusCode.PERMISSION_DENIED,
      "file:///etc/passwd" -> StatusCode.INVALID_ARGUMENT
    ).foreach((target, code) => fails(code)(base.redirectTo(target)))
    Seq("../y", "/a/%2e%2e/y", "https://u:p@b.com/y", "https://b.com\\@c.com/y", "//").foreach {
      t =>
        fails(StatusCode.INVALID_ARGUMENT)(base.redirectTo(t))
    }
  }

  test("should keep the path of a redirect that changes the query string only") {
    base.redirectTo("?t=1").url shouldBe "https://a.com/d/x.parquet?t=1"
  }

  test("should print no secret of a location it rejects") {
    Seq(
      "https://cdn.com/x?d=attachment; filename=\"a\"&sig=secret",
      "https://a.com/x.parquet?a=b c&sig=secret",
      "https://a.com/x.parquet#a 'secret",
      "https://user:pa/secret@host/x.parquet",
      "https://user:pa'secret@host/x.parquet",
      "https://user:secret@host:x/a b",
      "s3://b c/x.parquet?s3_secret_access_key=secret"
    ).foreach { t =>
      fails(StatusCode.INVALID_ARGUMENT)(RemoteLocation.parse(t))
        .getMessage
        .contains("secret") shouldBe false
      // A redirect's fragment is dropped, so that one is followed
      scala.util.Try(base.redirectTo(t)) match
        case scala.util.Failure(e) =>
          e.getMessage.contains("secret") shouldBe false
        case scala.util.Success(l) =>
          l.url.contains("secret") shouldBe false
    }
  }

  test("should hide every part of a URL's query string") {
    Seq(
      "from 'https://a.com/x?a=b c&sig=secret' limit 1",
      "from 'https://a.com/x?d=\"a\"&sig=secret' limit 1",
      "from \"https://a.com/x?d='a'&sig=secret\" limit 1",
      "from 'https://a.com/x?d=''a''&sig=secret' limit 1",
      "from 'az://c/x.parquet?sv=1&sig=secret' limit 1",
      "from 's3://a,https://h/x?sig=secret' limit 1",
      "from 'https://user:pa/secret@host/x.parquet' limit 1"
    ).foreach { t =>
      val s = UrlRedaction.redact(t)
      s.contains("secret") shouldBe false
      s.endsWith("limit 1") shouldBe true
      UrlRedaction.redact(s) shouldBe s
    }
  }

  test("should hide secrets wherever a URL stands in a text") {
    val q3 = "\"\"\""
    Seq(
      "'s3://a/b, https://user:secret@h/x' z",
      "\\\"s3://a/b\\\", \\\"https://u:secret@h/x\\\" z",
      "https://user:secret?ret@host/x z",
      "https://user:secret#@host/x z",
      "from ' https://a.com/x?a=b c&sig=secret' z",
      "'x,https://a.com/x?a=b c&sig=secret' z",
      s"from ${q3}https://a.com/x?d=\"a\"&sig=secret${q3} z",
      "FileScan(https://a.com/x?a=b c&sig=secret) z",
      "'https://a.com/x?a=b\n&sig=secret' z",
      "'https://a.com/x?u=https://b.com/y&sig=secret' z"
    ).foreach { t =>
      val s = UrlRedaction.redact(t)
      if s.contains("secret") || !s.endsWith(" z") && !t.contains("FileScan") then
        fail(s"${t} -> ${s}")
      UrlRedaction.redact(s) shouldBe s
    }
    // What is not a secret stays
    Seq(
      "from 'http://localhost:8080/d/a@b.parquet' where b = 'c'",
      "from 's3://b/part?/year=2024/*.parquet' where a = 1",
      "from 'https://a.com/x' where c = 'a@b' and d = '?'"
    ).foreach(t => UrlRedaction.redact(t) shouldBe t)
    UrlRedaction.redact("'https://a/x?y\\' where b = 'c'") shouldBe
      "'https://a/x?***' where b = 'c'"
    UrlRedaction.redact("'https://a/x?s=1' join 'https://b/y?s=2&t=3' z") shouldBe
      "'https://a/x?***' join 'https://b/y?***' z"
  }

  test("should show no part of a URL that can't be read as one") {
    Seq(
      "key:secret@host/",
      "https:user:secret@host/x",
      "https:cdn/x?sig=secret&next=https://a",
      "x?sig=secret&u=https://a",
      "https://user:secret?x@host/y"
    ).foreach(t => UrlRedaction.redactUrl(t).contains("secret") shouldBe false)
  }

  test("should find secrets in suppressed exceptions") {
    val e = Exception("failed")
    e.addSuppressed(Exception("GET https://a.com/x?sig=secret"))
    UrlRedaction.quotesSecret(e) shouldBe true
    UrlRedaction.quotesSecret(Exception("x", Exception("y"))) shouldBe false
  }

  test("should hide query strings and user info in text") {
    UrlRedaction.redact("from 'https://a.com/x.parquet?sig=secret' where a > 1 ? 2") shouldBe
      "from 'https://a.com/x.parquet?***' where a > 1 ? 2"
    UrlRedaction.redact("postgres://u:p@ss@h/db and HTTPS://a.com/x#secret") shouldBe
      "postgres://***@h/db and HTTPS://a.com/x#***"
    UrlRedaction.redact("https://a.com?x=1\nhttps://b.com/pkg@1/x") shouldBe
      "https://a.com?***\nhttps://b.com/pkg@1/x"
    Seq("", "a ? b", "Invalid https://a.com/x?***: not supported", "s3://b/part-?.parquet", "://")
      .foreach { s =>
        UrlRedaction.redact(s) shouldBe s
      }
  }

  private val named = RemoteAccessPolicy.allowPrefixes(
    Seq("s3://bucket/"),
    Map("sales" -> "s3://bucket/sales/", "web" -> "https://data.example.com/open/")
  )

  test("should find the location of a path, and take its prefix as allowed") {
    withPolicy(named) {
      def locationOf(path: String) = RemoteAccess.locationOf(path).map(_.name)
      for path <- Seq("s3://bucket/sales/x.parquet", "S3://bucket/sales/2026/*.parquet") do
        locationOf(path) shouldBe Some("sales")
      locationOf("https://data.example.com/open/x.csv") shouldBe Some("web")
      RemoteAccess.check("https://data.example.com/open/x.csv")
      for path <- Seq(
          "s3://bucket/sales",
          "s3://bucket/sales2/x.parquet",
          "s3://bucket/SALES/x.parquet",
          "s3://bucket/sal*/x.parquet",
          "s3a://bucket/sales/x.parquet",
          "s3://bucket/sales/../hr/x.parquet",
          "s3://bucket/sales/%2e%2e/hr/x.parquet",
          "s3://other/sales/x.parquet",
          "/bucket/sales/x.parquet"
        )
      do
        locationOf(path) shouldBe None
    }
  }

  test("should let what is in a location lead nowhere else") {
    withPolicy(named) {
      val sales = RemoteAccess.within("s3://bucket/sales/t/metadata/v1.metadata.json")
      RemoteAccess.check(RemoteLocation.parse("s3://bucket/sales/x.parquet"), sales)
      for path <- Seq("s3://bucket/hr/x.parquet", "https://data.example.com/open/x.csv") do
        // Allowed by itself
        RemoteAccess.check(path)
        fails(StatusCode.PERMISSION_DENIED)(RemoteAccess.check(RemoteLocation.parse(path), sales))
      // Not in a location, so only the policy of the process holds
      (RemoteAccess.within("s3://bucket/hr/x.parquet") eq RemoteAccessPolicy.Open) shouldBe true
    }
  }

  test("should make the same policy from its paths and locations") {
    val copy = RemoteAccessPolicy.allowPrefixes(named.paths, named.locationPaths)
    copy.paths shouldBe named.paths
    copy.locationPaths shouldBe named.locationPaths
  }

  for (why, locations) <- Seq(
      "one inside another"      -> Map("a" -> "s3://b/x/", "c" -> "s3://b/x/y/"),
      "one inside, as azure://" -> Map("a" -> "az://b/x/", "c" -> "azure://b/x/y/"),
      "two of one prefix"       -> Map("a" -> "s3://b/x/", "c" -> "s3://b/x/"),
      "one without a slash"     -> Map("a" -> "s3://b/x"),
      "one with a glob"         -> Map("a" -> "s3://b/*/"),
      "one with an upper case"  -> Map("Sales" -> "s3://b/x/"),
      "one with a dot"          -> Map("a.b" -> "s3://b/x/"),
      "one on http"             -> Map("a" -> "http://example.com/x/"),
      "one that isn't a remote" -> Map("a" -> "/data/")
    )
  do
    test(s"should refuse locations: ${why}") {
      fails(StatusCode.INVALID_ARGUMENT)(RemoteAccessPolicy.allowPrefixes(Nil, locations))
    }

  test("should refuse a path that is percent-encoded many times") {
    withPolicy(policy) {
      RemoteAccess.check("https://data.example.com/public/50%252525.parquet")
      fails(StatusCode.INVALID_ARGUMENT)(
        RemoteAccess.check(s"https://data.example.com/public/%${"25" * 20}.parquet")
      )
    }
  }

end RemoteAccessTest
