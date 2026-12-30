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
package wvlet.lang.server.auth

import wvlet.lang.access.Principal
import wvlet.lang.api.StatusCode
import wvlet.uni.auth.{Jwt, JwksVerifier, Oidc}
import wvlet.uni.http.{RequestAttribute, RequestAttributes, ServiceStatus}
import wvlet.uni.io.{FileSystem, IOPath}
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.{JSONArray, JSONBoolean, JSONDouble, JSONLong, JSONObject, JSONString}
import wvlet.uni.rx.Rx
import wvlet.uni.weaver.Weaver

import java.nio.charset.StandardCharsets
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.Base64
import scala.util.control.NonFatal

/**
  * Turns a bearer token into the [[Principal]] its requests run as. `None` means the token is not
  * one this authenticator issues, so the next one may try it; a token it issues but rejects (an
  * expired JWT) fails the returned `Rx`
  */
trait Authenticator:
  /** Whether this authenticator tells users apart, so the server may listen beyond loopback */
  def identifiesUsers: Boolean

  def authenticate(token: String): Option[Rx[Principal]]

  /**
    * The orgs this authenticator is known to sign `user` in with, where None is a sign-in without
    * an org. Empty when it can't tell, as for a user of an identity provider
    */
  def orgsOf(user: String): Set[Option[String]] = Set.empty

  /** What a token of this authenticator says about the request that carries it */
  def credential: Credential = Credential.SignIn

  /** When a valid token of this authenticator was made, if it says so */
  def issuedAtMillis(token: String): Option[Long] = None

  /** The user of `org` whom an operator's key names, if this authenticator has one */
  def userOfKey(user: String, org: Option[String]): Option[Principal] = None

object Authenticator:
  /** The identity the authentication filter sets on each RPC request */
  val identity: RequestAttribute[Principal] = RequestAttribute("wvlet.principal")

  /**
    * The principal of an RPC call. The server sets one on every RPC request (the admin when it runs
    * without authenticators), so a call without one is refused rather than run as anyone
    */
  def principalOf(attributes: RequestAttributes): Principal = attributes
    .get(identity)
    .getOrElse(throw unauthenticated)

  /** Try each authenticator in order; a token none of them issues is rejected */
  def chain(authenticators: Seq[Authenticator]): String => Rx[Principal] =
    token =>
      authenticators
        .iterator
        .flatMap(_.authenticate(token))
        .nextOption()
        .getOrElse(Rx.exception(unauthenticated))

  private[auth] def unauthenticated =
    ServiceStatus.UNAUTHENTICATED_U13.newException("Missing or invalid bearer token").noStackTrace

  private[auth] def utf8(s: String): Array[Byte] = s.getBytes(StandardCharsets.UTF_8)

end Authenticator

/**
  * The server's shared token (`WVLET_SERVER_TOKEN`), whose holders are the admin, as before
  * identities
  */
case class StaticTokenAuthenticator(token: String) extends Authenticator:
  private val expected = Authenticator.utf8(token)

  override def identifiesUsers: Boolean = false

  override def credential: Credential = Credential.ServerToken

  override def toString: String = "static token"

  override def authenticate(token: String): Option[Rx[Principal]] =
    Option.when(MessageDigest.isEqual(Authenticator.utf8(token), expected))(
      Rx.single(Principal.admin)
    )

/** One API key of an API key file. Only the SHA-256 of the key is stored */
case class ApiKeyEntry(
    sha256: String,
    user: String,
    groups: Seq[String] = Nil,
    org: Option[String] = None,
    admin: Boolean = false
):
  def principal: Principal = Principal(user, groups.toSet, org, admin)

/** The JSON shape of an API key file */
case class ApiKeyFile(keys: Seq[ApiKeyEntry] = Nil)

/**
  * Per-user API keys for service accounts and agents, kept as SHA-256 hashes (hex), so the file
  * holds no usable secret. A key is any opaque string; generate one with enough entropy (e.g.
  * `openssl rand -base64 32`)
  */
class ApiKeyAuthenticator(entries: Seq[ApiKeyEntry]) extends Authenticator:
  private val byHash: Map[String, Principal] =
    entries.foreach { e =>
      if !e.sha256.matches("[0-9a-fA-F]{64}") then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"The API key of ${e.user} is not a SHA-256 hex digest")
    }
    entries
      .groupBy(_.sha256.toLowerCase)
      .map { (hash, es) =>
        if es.size > 1 then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"API keys of ${es.map(_.user).mkString(", ")} have the same SHA-256")
        hash -> es.head.principal
      }

  override def identifiesUsers: Boolean = true

  override def toString: String = s"API keys (${byHash.size})"

  override def authenticate(token: String): Option[Rx[Principal]] =
    // Looking up the digest leaks no more than the digest's prefix, which reveals nothing of a key
    byHash.get(ApiKeyAuthenticator.sha256Hex(token)).map(Rx.single(_))

  override def orgsOf(user: String): Set[Option[String]] =
    entries.filter(_.user == user).map(_.org).toSet

  override def credential: Credential = Credential.ApiKey

  // Only the groups that all keys of the user have, and never a key's admin flag, so that a token
  // has no more rights than the key that made it
  override def userOfKey(user: String, org: Option[String]): Option[Principal] = entries
    .filter(e => e.user == user && e.org == org)
    .map(_.groups.toSet)
    .reduceOption(_ intersect _)
    .map(Principal(user, _, org))

end ApiKeyAuthenticator

object ApiKeyAuthenticator:
  /** The SHA-256 of a key, as lowercase hex: what an API key file stores */
  def sha256Hex(key: String): String =
    MessageDigest
      .getInstance("SHA-256")
      .digest(Authenticator.utf8(key))
      .map(b => f"${b & 0xff}%02x")
      .mkString

  /** Read an API key file (JSONC). A missing or invalid file stops the server */
  def load(path: String): ApiKeyAuthenticator =
    val p = IOPath.parse(path)
    if !FileSystem.exists(p) then
      throw StatusCode.FILE_NOT_FOUND.newException(s"API key file not found: ${path}")
    try
      val file = Weaver.of[ApiKeyFile].fromJSONValue(JSON.parse(FileSystem.readString(p)))
      // JSON's null is read as a null key
      if file.keys.contains(null) then
        throw StatusCode.INVALID_ARGUMENT.newException("keys has a null instead of a key")
      ApiKeyAuthenticator(file.keys)
    catch
      case NonFatal(e) =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Invalid API key file ${path}: ${e.getMessage}", e)

/**
  * How the claims of an identity provider's token map to a principal
  *
  * @param userClaim
  *   The claim naming the user; `sub` when the token lacks it
  * @param groupsClaim
  *   A claim holding a list of group names
  * @param orgClaim
  *   A claim naming the user's org
  * @param org
  *   The org of every user of this provider, when the tokens carry none
  */
case class OidcClaimMapping(
    userClaim: String = "email",
    groupsClaim: String = "groups",
    orgClaim: Option[String] = None,
    org: Option[String] = None
):
  def withUserClaim(name: String): OidcClaimMapping   = copy(userClaim = name)
  def withGroupsClaim(name: String): OidcClaimMapping = copy(groupsClaim = name)
  def withOrgClaim(name: String): OidcClaimMapping    = copy(orgClaim = Some(name))
  def noOrgClaim(): OidcClaimMapping                  = copy(orgClaim = None)
  def withOrg(org: String): OidcClaimMapping          = copy(org = Some(org))
  def noOrg(): OidcClaimMapping                       = copy(org = None)

  /**
    * The principal of a verified token; never an admin, which the access policy names. An email the
    * provider marks unverified is refused: with self-signup, anyone could claim a policy admin's
    * address
    */
  def principalOf(jwt: Jwt): Principal =
    val unverifiedEmail =
      userClaim == "email" &&
        jwt.claim("email_verified").exists(v => v != JSONBoolean(true) && v != JSONString("true"))
    if unverifiedEmail then
      throw Authenticator.unauthenticated
    val user = jwt
      .stringClaim(userClaim)
      .orElse(jwt.subject)
      .getOrElse(throw Authenticator.unauthenticated)
    val groups =
      jwt.claim(groupsClaim) match
        case Some(JSONArray(vs)) =>
          vs.collect { case JSONString(g) =>
              g
            }
            .toSet
        case Some(JSONString(g)) =>
          Set(g)
        case _ =>
          Set.empty[String]
    Principal(user, groups, orgClaim.flatMap(jwt.stringClaim).orElse(org))

end OidcClaimMapping

/**
  * Verifies JWTs of an OpenID Connect provider (signature with the provider's published keys,
  * issuer, audience, and expiry) and maps their claims to a principal. Tokens that are not JWTs are
  * left to the other authenticators
  */
class OidcAuthenticator(verifier: JwksVerifier, mapping: OidcClaimMapping) extends Authenticator:
  override def identifiesUsers: Boolean = true

  override def toString: String = s"OIDC ${verifier}"

  override def authenticate(token: String): Option[Rx[Principal]] =
    Option.when(OidcAuthenticator.looksLikeJwt(token))(
      verifier.verify(token).map(mapping.principalOf)
    )

  // Asked only about tokens that `authenticate` let in
  override def issuedAtMillis(token: String): Option[Long] =
    try
      JSON.parse(String(Base64.getUrlDecoder.decode(token.split('.')(1)), UTF_8)) match
        case o: JSONObject =>
          o.get("iat")
            .collect {
              case n: JSONLong =>
                n.v * 1000
              case n: JSONDouble =>
                (n.v * 1000).toLong
            }
        case _ =>
          None
    catch
      case NonFatal(_) =>
        None

object OidcAuthenticator:
  /** An authenticator for tokens of `issuer` issued for `audience` (the client id, usually) */
  def apply(issuer: String, audience: String, mapping: OidcClaimMapping): OidcAuthenticator = apply(
    issuer,
    Seq(audience),
    mapping
  )

  /** An authenticator for tokens of `issuer` issued for any of `audiences` */
  def apply(issuer: String, audiences: Seq[String], mapping: OidcClaimMapping): OidcAuthenticator =
    new OidcAuthenticator(Oidc.verifier(issuer).withAudience(audiences*), mapping)

  // A compact JWS has three dot-separated parts
  private def looksLikeJwt(token: String): Boolean = token.count(_ == '.') == 2
