package wvlet.lang.engine.catalog

import wvlet.lang.access.*
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.remote.LocationIdentity
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.lang.compiler.remote.RemoteLocation
import wvlet.uni.cloud.AwsCredentialsProvider
import wvlet.uni.json.JSON
import wvlet.uni.test.UniTest

/** What the server asks STS for, and which S3 settings a path gets */
class LocationSessionTest extends UniTest:
  private val role = "arn:aws:iam::123456789012:role/reader"

  private def policy(path: String, role: String = role, reads: Boolean = true): String =
    LocationCredentials.policyOf(
      role,
      RemoteLocation.parse(path),
      Option.when(reads)(Privilege.read)
    )

  test("should name only the prefix in the policy of a session") {
    policy("s3://lake/eu/") shouldBe
      """{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":"arn:aws:s3:::lake/eu/*"},{"Effect":"Allow","Action":["s3:ListBucket"],"Resource":"arn:aws:s3:::lake","Condition":{"StringLike":{"s3:prefix":"eu/*"}}},{"Effect":"Allow","Action":["kms:Decrypt"],"Resource":"*","Condition":{"StringLike":{"kms:ViaService":"s3.*.amazonaws.com*"}}}]}"""
    // S3 gets no prefix with a listing of a whole bucket
    policy("s3://lake/") shouldBe
      """{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":"arn:aws:s3:::lake/*"},{"Effect":"Allow","Action":["s3:ListBucket"],"Resource":"arn:aws:s3:::lake"},{"Effect":"Allow","Action":["kms:Decrypt"],"Resource":"*","Condition":{"StringLike":{"kms:ViaService":"s3.*.amazonaws.com*"}}}]}"""
    policy("s3://lake/eu/", "arn:aws-cn:iam::123456789012:role/r") shouldContain
      "arn:aws-cn:s3:::lake/eu/*"
  }

  test("should not let a prefix change the policy") {
    // `$` would start a policy variable, and a quote would end the text
    policy("s3://lake/a${aws:username}/") shouldContain "lake/a${$}{aws:username}/*"
    val quoted = policy("s3://lake/a\",\"Effect\":\"x/")
    JSON.parse(quoted)
    quoted shouldContain "a\\\",\\\"Effect"
  }

  test("should let a session to write only add and replace objects under the prefix") {
    LocationCredentials.policyOf(
      role,
      RemoteLocation.parse("s3://lake/eu/"),
      Some(Privilege.write)
    ) shouldBe
      """{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:PutObject","s3:AbortMultipartUpload"],"Resource":"arn:aws:s3:::lake/eu/*"},{"Effect":"Allow","Action":["kms:GenerateDataKey","kms:Decrypt"],"Resource":"*","Condition":{"StringLike":{"kms:ViaService":"s3.*.amazonaws.com*"}}}]}"""
  }

  test("should allow nothing without a grant") {
    policy("s3://lake/eu/", reads = false) shouldBe
      """{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"*","Resource":"*"}]}"""
  }

  test("should name each user in the characters and the length that STS takes") {
    LocationCredentials.sessionNameOf("eva@example.com") shouldBe "wvlet-eva@example.com"
    val users = Seq("山田", "山本", "a b", "a_b", "x" * 200, "x" * 201, "")
    val names = users.map(LocationCredentials.sessionNameOf)
    names.distinct.size shouldBe users.size
    names.foreach { n =>
      n.matches("[A-Za-z0-9_+=,.@-]{2,64}") shouldBe true
    }
    users
      .map(LocationCredentials.tagOf)
      .foreach { t =>
        t.matches("[A-Za-z0-9 _.:/=+@-]{0,256}") shouldBe true
      }
  }

  test("should give each user, location, and right settings of their own") {
    val before = RemoteAccess.policy
    RemoteAccess.setProcessPolicy(
      RemoteAccessPolicy.allowPrefixes(
        Seq("s3://lake/free/"),
        Map("eu" -> "s3://lake/eu/", "us" -> "s3://lake/us/", "old" -> "s3://store/old/"),
        Map(
          "eu"  -> LocationIdentity(role = Some(role)),
          "us"  -> LocationIdentity(role = Some(role)),
          "old" -> LocationIdentity(profile = Some("old-store"))
        )
      )
    )
    try
      val access                                     = InMemoryAccessControl(AccessPolicy())
      val (eva, uma)                                 = (Principal("eva"), Principal("uma"))
      def of(p: Principal, path: String): S3Settings = LocationCredentials(p, access).settingsOf(
        path,
        S3Settings.default.withAnonymous(true)
      )
      def grant(location: String, p: Principal): Unit = access.grant(
        Grant(Privilege.read, SecurableObject.location(location), Grantee.User(p.user))
      )
      // Nothing changes where a location has no identity
      of(eva, "s3://lake/free/x") shouldBe S3Settings.default.withAnonymous(true)
      val denied = of(eva, "s3://lake/eu/x")
      denied.anonymous shouldBe false
      grant("eu", eva)
      grant("eu", uma)
      val granted = of(eva, "s3://lake/eu/x")
      granted shouldBe of(eva, "s3://lake/eu/y")
      Seq(denied, granted, of(uma, "s3://lake/eu/x"), of(eva, "s3://lake/us/x"))
        .distinct
        .size
        .shouldBe(4)
      granted.toString.contains("eva") shouldBe false

      // The keys of a profile can't be narrowed, so there are none without a grant
      intercept[WvletLangException](of(eva, "s3://store/old/x")).statusCode shouldBe
        StatusCode.PERMISSION_DENIED
      grant("old", eva)
      of(eva, "s3://store/old/x").credentials.isDefined shouldBe true
    finally
      RemoteAccess.setProcessPolicy(before)
    end try
  }

  test("should refuse the credentials of another location, and take those of a catalog") {
    val before = RemoteAccess.policy
    RemoteAccess.setProcessPolicy(
      RemoteAccessPolicy.allowPrefixes(
        Nil,
        Map("eu" -> "s3://lake/eu/", "us" -> "s3://lake/us/"),
        Seq("eu", "us").map(_ -> LocationIdentity(role = Some(role))).toMap
      )
    )
    try
      val file = RemoteLocation.parse("s3://lake/eu/x")
      val of   = LocationCredentials(Principal("eva"), InMemoryAccessControl(AccessPolicy()))
      def refused(s: S3Settings) =
        intercept[WvletLangException](LocationCredentials.require(file, s)).statusCode shouldBe
          StatusCode.PERMISSION_DENIED
      refused(S3Settings.default)
      refused(of.settingsOf("s3://lake/us/x", S3Settings.default))
      LocationCredentials.require(file, of.settingsOf("s3://lake/eu/x", S3Settings.default))
      LocationCredentials.require(file, S3Settings.default.withCredentials("iceberg-rest/1"))
    finally
      RemoteAccess.setProcessPolicy(before)
  }

  test("should drop credentials that nobody used for a day, and take them again") {
    val none = AwsCredentialsProvider.anonymous
    val t    = System.currentTimeMillis()
    LocationCredentials.register("location/idle/1", none, t)
    S3Credentials.provider("location/idle/1")
    LocationCredentials.register("location/idle/2", none, t + LocationCredentials.IdleMillis + 1)
    intercept[IllegalStateException](S3Credentials.provider("location/idle/1").credentials)
    LocationCredentials.register("location/idle/1", none, t + LocationCredentials.IdleMillis + 2)
    S3Credentials.provider("location/idle/1").credentials shouldBe none.credentials
  }

  test("should take a role only for a location on S3") {
    intercept[WvletLangException](
      RemoteAccessPolicy.allowPrefixes(
        Nil,
        Map("g" -> "gs://lake/g/"),
        Map("g" -> LocationIdentity(role = Some(role)))
      )
    ).getMessage shouldContain "only s3://"
  }

end LocationSessionTest
