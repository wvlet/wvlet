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

import wvlet.lang.access.AccessControl
import wvlet.lang.access.Principal
import wvlet.lang.access.Privilege
import wvlet.lang.access.SecurableObject
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.remote.LocationIdentity
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteLocation
import wvlet.lang.compiler.remote.StorageLocation
import wvlet.uni.cloud.AwsCredentials
import wvlet.uni.cloud.AwsCredentialsProvider
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.lang.engine.expr.Encoding

import scala.collection.mutable

/**
  * The credentials that `principal` reads the named locations with, for those that have a
  * [[LocationIdentity]]. What a session of a role may do is made from the grants that the principal
  * has when a query asks, not from what the access check said: the store refuses a user without a
  * grant also when that check was missed
  */
final class LocationCredentials(principal: Principal, accessControl: AccessControl):
  import LocationCredentials.*

  /**
    * `s3` with the credentials for `path`; `s3` itself for a path in no location with an identity
    */
  def settingsOf(path: String, s3: S3Settings): S3Settings =
    RemoteAccess.locationOf(path).flatMap(l => l.identity.map(l -> _)) match
      case Some((l, identity)) =>
        s3.withAnonymous(false).withCredentials(idOf(l, identity, s3, Privilege.read))
      case None =>
        s3

  /**
    * `s3` with the credentials to write `path`, which can read nothing. A server writes only for
    * those with a grant to write the location of the path, so nothing without an access policy
    */
  def settingsForWriting(path: String, s3: S3Settings): S3Settings =
    RemoteAccess.locationOf(path) match
      case Some(l) if !accessControl.isAllowAll =>
        if !has(l, Privilege.write) then
          throw denied(l, Privilege.write)
        l.identity
          .fold(s3)(i => s3.withAnonymous(false).withCredentials(idOf(l, i, s3, Privilege.write)))
      case _ =>
        RemoteAccess.checkWrite(path)
        s3

  private def has(l: StorageLocation, p: Privilege): Boolean =
    accessControl.isAllowAll || accessControl.isAdmin(principal) ||
      accessControl.check(principal, SecurableObject.location(l.name), p)

  private def denied(l: StorageLocation, p: Privilege): WvletLangException = StatusCode
    .PERMISSION_DENIED
    .newException(s"${principal.user} has no grant to ${p} location ${l.name}")

  // For `right` alone, which is to read or to write
  private def idOf(
      l: StorageLocation,
      identity: LocationIdentity,
      s3: S3Settings,
      right: Privilege
  ): String =
    val granted = has(l, right)
    // Settings are printed, so the id names no user
    val parts = Seq(
      l.path,
      identity.toString,
      principal.user,
      principal.org.toString,
      right.toString,
      granted.toString,
      s3.region.toString,
      s3.endpoint.toString
    )
    val id = s"${IdPrefix}${l.name}/${digestOf(parts)}"
    identity.role match
      case Some(role) =>
        register(
          id,
          source.assume(
            RoleSession(
              role,
              identity.externalId,
              sessionNameOf(principal.user),
              policyOf(role, l.prefix, Option.when(granted)(right)),
              tagsOf(principal),
              s3.region
            )
          )
        )
      case None =>
        // Nothing but this check narrows the keys of a profile
        if !granted then
          throw denied(l, right)
        register(id, identity.profile.fold(AwsCredentialsProvider.default)(source.profile))
    id

  end idOf

end LocationCredentials

object LocationCredentials:
  /** One session of a role: who it is for, and the only things it may do */
  case class RoleSession(
      role: String,
      externalId: Option[String],
      name: String,
      policy: String,
      tags: Map[String, String],
      region: Option[String]
  )

  /** Where credentials come from */
  trait Source:
    def assume(s: RoleSession): AwsCredentialsProvider
    def profile(name: String): AwsCredentialsProvider

  object Source:
    /** STS, asked with the credentials of this process, and the AWS profiles of this host */
    val aws: Source =
      new Source:
        // One, which keeps what it resolved
        private lazy val own = AwsCredentialsProvider.default

        override def assume(s: RoleSession): AwsCredentialsProvider = AwsCredentialsProvider
          .assumeRole(
            own,
            s.role,
            externalId = s.externalId,
            sessionName = s.name,
            region = s.region,
            sessionPolicy = Some(s.policy),
            sessionTags = s.tags
          )

        override def profile(name: String): AwsCredentialsProvider = AwsCredentialsProvider.profile(
          name
        )

  @volatile
  private[catalog] var source: Source = Source.aws

  /** Ask `s` for credentials: for tests, which must not use those of the user */
  private[lang] def setSource(s: Source): Unit = source = s

  /**
    * Refuse to read `l` with the settings `s` when its location has an identity that `s` doesn't
    * use. A reader that missed [[LocationCredentials.settingsOf]] would read as the server itself,
    * or with the rights on another location. The credentials of a catalog, for its tables, pass
    */
  private[catalog] def require(l: RemoteLocation, s: S3Settings): Unit =
    if s.credentials.forall(_.startsWith(IdPrefix)) then
      RemoteAccess
        .locationOf(l)
        .filter(at =>
          at.identity.isDefined && !s.credentials.exists(_.startsWith(s"${IdPrefix}${at.name}/"))
        )
        .foreach { at =>
          throw StatusCode
            .PERMISSION_DENIED
            .newException(
              s"Reading ${l.display} is not allowed here: location ${at.name} is read only with " +
                "credentials of the user, by queries that name a path in it"
            )
        }

  private val IdPrefix = "location/"

  // When a query last used each id. Credentials last an hour at most, and a query may ask for new
  // ones as long as it runs
  private val lastUse             = mutable.HashMap.empty[String, Long]
  private[catalog] val IdleMillis = 24L * 60 * 60 * 1000

  /** Keep `provider` for `id` unless there is one, and drop those that were idle too long */
  private[catalog] def register(
      id: String,
      provider: => AwsCredentialsProvider,
      now: Long = System.currentTimeMillis()
  ): Unit = lastUse.synchronized {
    if !lastUse.contains(id) then
      S3Credentials.register(id, Touching(id, provider))
    lastUse(id) = now
    val idle = lastUse.collect {
      case (other, last) if now - last > IdleMillis =>
        other
    }
    idle.foreach { other =>
      lastUse.remove(other)
      S3Credentials.remove(other)
    }
  }

  private class Touching(id: String, p: AwsCredentialsProvider) extends AwsCredentialsProvider:
    override def name: String                        = p.name
    override def credentials: Option[AwsCredentials] =
      lastUse.synchronized {
        if lastUse.contains(id) then
          lastUse(id) = System.currentTimeMillis()
      }
      p.credentials

  // With their lengths, so that no two lists give the same text
  private def digestOf(parts: Seq[String]): String = Encoding
    .sha256(parts.map(p => s"${p.length}:${p}").mkString)
    .take(32)

  private def isAlnum(c: Char): Boolean =
    c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'

  // `s` in the characters and the length that STS takes. A digest keeps apart what gets equal
  private def fitting(s: String, symbols: String, max: Int): String =
    val t = s.map(c =>
      if isAlnum(c) || symbols.indexOf(c.toInt) >= 0 then
        c
      else
        '_'
    )
    if t == s && t.length <= max then
      t
    else
      s"${t.take(max - 13)}-${digestOf(Seq(s)).take(12)}"

  private[catalog] def sessionNameOf(user: String): String =
    s"wvlet-${fitting(user, "_+=,.@-", 58)}"

  private[catalog] def tagsOf(p: Principal): Map[String, String] =
    Map("user" -> tagOf(p.user)) ++ p.org.map(o => "org" -> tagOf(o))

  private[catalog] def tagOf(value: String): String = fitting(value, " _.:/=+-@", 256)

  /**
    * The session policy for the objects under `prefix`: to read and list them, to write them, or
    * nothing. A write can't delete, but it can replace. The listing condition holds for no request
    * without a prefix, so a missing object is answered with 403, not 404
    */
  private[catalog] def policyOf(
      role: String,
      prefix: RemoteLocation,
      right: Option[Privilege]
  ): String =
    if right.isEmpty then
      """{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"*","Resource":"*"}]}"""
    else
      val key    = escaped(prefix.path.drop(1)) + "*"
      val bucket = bucketArn(role, prefix.host)
      // A listing of a whole bucket has no prefix, which would match no condition
      val condition =
        if key == "*" then
          ""
        else
          s""","Condition":{"StringLike":{"s3:prefix":${quoted(key)}}}"""
      val objects    = s"${bucket}/${key}"
      val statements =
        if right.contains(Privilege.write) then
          Seq(
            allow(Seq("s3:PutObject", "s3:AbortMultipartUpload"), objects),
            // An upload in parts decrypts too
            kms("kms:GenerateDataKey", "kms:Decrypt")
          )
        else
          Seq(
            allow(Seq("s3:GetObject"), objects),
            allow(Seq("s3:ListBucket"), bucket, condition),
            kms("kms:Decrypt")
          )
      s"""{"Version":"2012-10-17","Statement":${statements.mkString("[", ",", "]")}}"""
    end if

  end policyOf

  private def quoted(s: String): String = wvlet.uni.json.JSON.JSONString(s).toJSON

  // `$` starts a policy variable
  private def escaped(key: String): String = key.replace("$", "${$}")

  // Of `aws`, or of another partition, such as `aws-cn`
  private def bucketArn(role: String, bucket: String): String =
    s"arn:${role.split(':').lift(1).getOrElse("aws")}:s3:::${bucket}"

  private def allow(actions: Seq[String], resource: String, condition: String = ""): String =
    val names = actions.map(quoted).mkString("[", ",", "]")
    s"""{"Effect":"Allow","Action":${names},"Resource":${quoted(resource)}${condition}}"""

  /**
    * The session policy to get these objects alone, and those whose keys start with one of
    * `prefixes`. No key has a `*` or a `?`
    */
  private[catalog] def policyOfObjects(
      role: String,
      objects: Seq[ObjectUri],
      prefixes: Seq[ObjectUri] = Nil
  ): String =
    def arnOf(o: ObjectUri) = s"${bucketArn(role, o.bucket)}/${escaped(o.key)}"
    val arns                = (objects.map(arnOf) ++ prefixes.map(p => s"${arnOf(p)}*"))
      .map(quoted)
      .mkString("[", ",", "]")
    val gets = s"""{"Effect":"Allow","Action":["s3:GetObject"],"Resource":${arns}}"""
    s"""{"Version":"2012-10-17","Statement":[${gets},${kms("kms:Decrypt")}]}"""

  // For objects encrypted with a key of KMS: only through S3, and only what the role may use
  private def kms(actions: String*): String = allow(
    actions,
    "*",
    ""","Condition":{"StringLike":{"kms:ViaService":"s3.*.amazonaws.com*"}}"""
  )

end LocationCredentials
