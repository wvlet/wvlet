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
import wvlet.uni.log.LogSupport
import wvlet.uni.rx.Rx

import java.security.MessageDigest
import java.security.SecureRandom
import java.util.Base64
import java.util.concurrent.ConcurrentHashMap
import scala.concurrent.duration.*

/** Hears what happens to API tokens, for the audit log. Must not throw */
trait TokenAudit:
  /** `kind` is `create_token`, `revoke_token`, or `use_token` for a refused use */
  def tokenEvent(kind: String, by: Principal, token: TokenRecord, allowed: Boolean): Unit

object TokenAudit:
  val none: TokenAudit = (_, _, _, _) => ()

/** How a request showed who sent it, which decides whether it may make tokens */
enum Credential:
  /** `WVLET_SERVER_TOKEN`, or a server without authenticators: nobody in particular */
  case ServerToken
  case ApiKey
  case SignIn
  case ApiToken

/**
  * API tokens that users make, which expire and can be revoked.
  *
  * A token is `wvt_<id>_<secret>`. It acts with what the server last learned about its user, and
  * not with a copy from the day it was made: for a user of an identity provider, the claims of
  * their last sign-in, and for a user of an API key, the entries of the key file. A user who hasn't
  * signed in for `maxAbsence` may be gone, so their tokens stop until they do.
  *
  * @param others
  *   the server's other authenticators, which vouch for people
  */
class ApiTokens(
    store: TokenStore,
    others: Seq[Authenticator],
    audit: TokenAudit = TokenAudit.none,
    val maxLifetime: FiniteDuration = ApiTokens.MaxLifetime,
    maxAbsence: FiniteDuration = ApiTokens.MaxAbsence,
    nowMillis: () => Long = () => System.currentTimeMillis()
) extends Authenticator
    with LogSupport:
  import ApiTokens.*

  // Writers hold `this` and publish a new map only once it is stored
  @volatile
  private var tokens: Map[String, TokenRecord] = Map.empty

  @volatile
  private var users: Map[String, SeenUser] = Map.empty

  // Set while what `users` holds isn't stored, and when storing it was last tried
  @volatile
  private var unsavedSince: Option[Long] = None

  @volatile
  private var isLoaded = false

  /**
    * Read the store. Only once this server owns it: what another one still writes would be lost,
    * such as a revocation. Until then, no token works
    */
  def load(): Unit = synchronized {
    val data = store.load()
    tokens = data.tokens.map(t => t.id -> t).toMap
    users = data.users.map(u => u.user -> u).toMap
    isLoaded = true
  }

  private val reported = ConcurrentHashMap[String, java.lang.Long]()

  override def identifiesUsers: Boolean = true
  override def toString: String         = "API tokens"

  override def orgsOf(user: String): Set[Option[String]] =
    tokens.values.filter(t => t.isService && t.user == user && isLive(t)).map(_.org).toSet

  override def authenticate(token: String): Option[Rx[Principal]] =
    Option.when(isApiToken(token)) {
      principalOf(token).fold(Rx.exception(Authenticator.unauthenticated))(Rx.single(_))
    }

  private def principalOf(token: String): Option[Principal] = idOf(token)
    .flatMap(tokens.get)
    .filter(t => sameHash(t.sha256, ApiKeyAuthenticator.sha256Hex(token)))
    .flatMap { t =>
      val principal = Option.when(isLive(t))(ownerOf(t)).flatten
      if principal.isDefined then
        used(t)
      else
        refused(t)
      principal
    }

  private def isLive(t: TokenRecord): Boolean =
    t.revokedAtMillis.isEmpty && nowMillis() < t.expiresAtMillis

  /** Who the token acts as now. None if nobody vouches for its user any more */
  private def ownerOf(t: TokenRecord): Option[Principal] =
    if t.isService then
      Some(Principal(t.user, Set.empty, t.org))
    else if t.byKey then
      others.iterator.flatMap(_.userOfKey(t.user, t.org)).nextOption()
    else
      users
        .get(t.user)
        .filter(u => u.org == t.org && nowMillis() - u.seenAtMillis < maxAbsence.toMillis)
        .map(u => Principal(u.user, u.groups.toSet, u.org))

  /**
    * The principal that another authenticator found for a request. Learns about users who sign in,
    * and refuses the names of service accounts, which only tokens can act as
    *
    * @param issuedAtMillis
    *   when the identity provider made the token of a sign-in
    */
  private def signedIn(
      principal: Principal,
      by: Credential,
      issuedAtMillis: Option[Long]
  ): Principal =
    if principal.user.startsWith(ServicePrefix) then
      throw Authenticator.unauthenticated
    if by == Credential.SignIn && isLoaded then
      val now  = nowMillis()
      val seen = SeenUser(
        principal.user,
        principal.org,
        principal.groups.toSeq.sorted,
        seenAtMillis = now,
        issuedAtMillis = issuedAtMillis.getOrElse(now).min(now)
      )
      if isNews(seen) || unsavedSince.exists(now - _ >= SaveRetryMillis) then
        learn(seen)
    principal

  private def isNews(seen: SeenUser): Boolean = users
    .get(seen.user)
    .forall { old =>
      // Another client may still send an older token, with rights that the user has lost since
      seen.issuedAtMillis >= old.issuedAtMillis && (
        old.org != seen.org || old.groups != seen.groups ||
          // Every request signs in, so a write for each would be too many
          seen.seenAtMillis - old.seenAtMillis >= SeenIntervalMillis
      )
    }

  private def learn(seen: SeenUser): Unit = synchronized {
    // Rights that were lost count at once, also if the write fails
    if isNews(seen) then
      users = users.updated(seen.user, seen)
      unsavedSince = Some(0L)
    if unsavedSince.isDefined then
      try
        save(tokens, users)
      catch
        case e: Exception =>
          unsavedSince = Some(nowMillis())
          warn(s"Failed to store the sign-in of a user: ${e.getMessage}")
  }

  /** Checks a request's token: these tokens, then the other authenticators in their order */
  def authenticateAny(token: String): Rx[Principal] = authenticate(token).getOrElse {
    others
      .iterator
      .flatMap(a =>
        a.authenticate(token).map(_.map(signedIn(_, a.credential, a.issuedAtMillis(token))))
      )
      .nextOption()
      .getOrElse(Rx.exception(Authenticator.unauthenticated))
  }

  /** What kind of token a request has. None if it can't be told */
  def credentialOf(bearer: String): Option[Credential] =
    if isApiToken(bearer) then
      Some(Credential.ApiToken)
    else
      others.find(_.authenticate(bearer).isDefined).map(_.credential)

  /**
    * Make a token, and return it with its record. This is the only time that the token is known
    *
    * @param service
    *   the service account of `org` to make it for, instead of `by`
    */
  def create(
      by: Principal,
      credential: Credential,
      name: String,
      lifetime: FiniteDuration,
      service: Option[String],
      org: Option[String]
  ): (String, TokenRecord) =
    if credential == Credential.ApiToken then
      throw StatusCode
        .PERMISSION_DENIED
        .newException("A token can't make tokens. Sign in, or use an API key")
    if service.isEmpty && credential == Credential.ServerToken then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          "The server's own token stands for no user. Sign in, or make a token of a service account"
        )
    if name.isEmpty || name.length > MaxNameLength || name.exists(_.isControl) then
      throw invalid(s"The name of a token must have 1 to ${MaxNameLength} characters")
    if lifetime < 1.minute || lifetime > maxLifetime then
      throw invalid(s"A token must expire within ${maxLifetime.toDays} days")
    val serviceUser = service.map(serviceUserOf(_, org))
    val now         = nowMillis()
    val id          = newId()
    val token       = s"${TokenPrefix}${id}_${randomText(SecretBytes)}"
    val record      = TokenRecord(
      id = id,
      sha256 = ApiKeyAuthenticator.sha256Hex(token),
      name = name,
      user = serviceUser.getOrElse(by.user),
      org =
        if serviceUser.isDefined then
          org
        else
          by.org
      ,
      isService = serviceUser.isDefined,
      byKey = serviceUser.isEmpty && credential == Credential.ApiKey,
      createdBy = by.user,
      createdAtMillis = now,
      expiresAtMillis = now + lifetime.toMillis
    )
    synchronized {
      val held          = holderOf(record)
      val (live, ended) = tokens.values.toSeq.filter(holderOf(_) == held).partition(isLive)
      val limit         =
        if record.isService then
          MaxServiceTokensPerOrg
        else
          MaxTokensPerUser
      if live.size >= limit then
        throw StatusCode
          .RESOURCE_EXHAUSTED
          .newException(
            s"There are ${limit} tokens of ${held._1} already. Revoke one that isn't used any more"
          )
      // Those that ended last stay in the list for a while
      val forgotten = ended.sortBy(-endOf(_)).drop(limit).map(_.id).toSet
      val kept      = tokens.filter((id, t) =>
        now - endOf(t) < KeptAfterEndMillis && !forgotten.contains(id)
      )
      publish(kept.updated(id, record))
    }
    audit.tokenEvent("create_token", by, record, allowed = true)
    (token, record)

  end create

  /** Tokens that `visible` admits, newest first */
  def list(visible: TokenRecord => Boolean): Seq[TokenRecord] = tokens
    .values
    .filter(visible)
    .toSeq
    .sortBy(t => (-t.createdAtMillis, t.id))

  /** Stop a token from its next use on. None if `visible` doesn't admit it, or it doesn't exist */
  def revoke(by: Principal, id: String, visible: TokenRecord => Boolean): Option[TokenRecord] =
    val (result, isNew) = synchronized {
      tokens.get(id).filter(visible) match
        case Some(t) if t.revokedAtMillis.isEmpty =>
          val revoked = t.copy(revokedAtMillis = Some(nowMillis()), revokedBy = Some(by.user))
          publish(tokens.updated(id, revoked))
          (Some(revoked), true)
        case t =>
          (t, false)
    }
    if isNew then
      result.foreach(audit.tokenEvent("revoke_token", by, _, allowed = true))
    result

  // The caller holds `this`
  private def publish(changed: Map[String, TokenRecord]): Unit =
    save(changed, users)
    tokens = changed

  private def save(tokens: Map[String, TokenRecord], users: Map[String, SeenUser]): Unit =
    // Someone whose sign-in is too old to count is learned again at the next one
    val current = users.values.filter(u => nowMillis() - u.seenAtMillis < maxAbsence.toMillis)
    store.save(
      TokenData(tokens = tokens.values.toSeq.sortBy(_.id), users = current.toSeq.sortBy(_.user))
    )
    unsavedSince = None

  private def used(t: TokenRecord): Unit =
    val now                   = nowMillis()
    def isDue(t: TokenRecord) = t.lastUsedAtMillis.forall(now - _ >= UsedIntervalMillis)
    if isDue(t) then
      synchronized {
        // Another request may have done it, or revoked the token
        tokens
          .get(t.id)
          .filter(isDue)
          .foreach { current =>
            // In memory first, so that a full disk isn't tried again for every request
            tokens = tokens.updated(t.id, current.copy(lastUsedAtMillis = Some(now)))
            try
              save(tokens, users)
            catch
              case e: Exception =>
                warn(s"Failed to store the use of token ${t.id}: ${e.getMessage}")
          }
      }

  private def refused(t: TokenRecord): Unit =
    val now      = nowMillis()
    var isReport = false
    reported.compute(
      t.id,
      (_, last) =>
        isReport = last == null || now - last.longValue >= RefusedIntervalMillis
        if isReport then
          java.lang.Long.valueOf(now)
        else
          last
    )
    if isReport then
      audit.tokenEvent("use_token", Principal(t.user, Set.empty, t.org), t, allowed = false)

  private def newId(): String =
    val id = randomText(IdBytes).replace('_', '0').replace('-', '1')
    if tokens.contains(id) then
      newId()
    else
      id

end ApiTokens

object ApiTokens:
  val TokenPrefix: String   = "wvt_"
  val ServicePrefix: String = "service/"

  val MaxLifetime: FiniteDuration     = 365.days
  val DefaultLifetime: FiniteDuration = 90.days
  val MaxAbsence: FiniteDuration      = 30.days

  val MaxNameLength: Int          = 100
  val MaxTokensPerUser: Int       = 100
  val MaxServiceTokensPerOrg: Int = 1000

  private val ServiceName = "[A-Za-z0-9._-]{1,64}"
  private val IdBytes     = 12
  private val SecretBytes = 32

  private val SeenIntervalMillis    = 1.hour.toMillis
  private val UsedIntervalMillis    = 1.hour.toMillis
  private val SaveRetryMillis       = 1.minute.toMillis
  private val RefusedIntervalMillis = 1.minute.toMillis
  private val KeptAfterEndMillis    = 90.days.toMillis

  private val random = SecureRandom()

  /** The user that the tokens of a service account act as */
  def serviceUserOf(service: String, org: Option[String]): String =
    if !service.matches(ServiceName) then
      throw invalid(
        "The name of a service account must have 1 to 64 letters, digits, '.', '_', or '-'"
      )
    s"${ServicePrefix}${org.getOrElse(throw invalid("A service account needs an org"))}/${service}"

  // The service accounts of an org share a limit, since an org's admin can make up any number
  private def holderOf(t: TokenRecord): (String, Option[String]) =
    if t.isService then
      (s"${ServicePrefix}${t.org.getOrElse("")}", t.org)
    else
      (t.user, t.org)

  private def randomText(bytes: Int): String =
    val b = new Array[Byte](bytes)
    random.nextBytes(b)
    Base64.getUrlEncoder.withoutPadding.encodeToString(b)

  /** Whether a bearer token claims to be one of these, so that no other authenticator sees it */
  def isApiToken(token: String): Boolean = token.startsWith(TokenPrefix)

  private def idOf(token: String): Option[String] =
    token.stripPrefix(TokenPrefix).split("_", 2) match
      case Array(id, _) =>
        Some(id)
      case _ =>
        None

  private def sameHash(a: String, b: String): Boolean = MessageDigest.isEqual(
    Authenticator.utf8(a),
    Authenticator.utf8(b)
  )

  private def endOf(t: TokenRecord): Long =
    t.revokedAtMillis.fold(t.expiresAtMillis)(_.min(t.expiresAtMillis))

  private def invalid(message: String) = StatusCode.INVALID_ARGUMENT.newException(message)

end ApiTokens
