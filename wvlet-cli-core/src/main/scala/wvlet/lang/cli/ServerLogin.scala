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
package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.api.v1.access.AccessApi
import wvlet.lang.api.v1.access.AccessApi.LoginConfig
import wvlet.lang.api.v1.access.AccessApi.WhoAmI
import wvlet.lang.api.v1.frontend.FrontendRPC
import wvlet.lang.compiler.WvletHome
import wvlet.uni.auth.OAuthClient
import wvlet.uni.auth.OAuthException
import wvlet.uni.auth.TokenStore
import wvlet.uni.http.Http
import wvlet.uni.http.HttpException
import wvlet.uni.http.HttpMethod
import wvlet.uni.http.Request
import wvlet.uni.io.FileSystem
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONDouble
import wvlet.uni.json.JSON.JSONLong
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.log.LogSupport
import wvlet.uni.util.Base64
import wvlet.uni.weaver.Weaver

import scala.util.control.NonFatal

/**
  * `wvlet server login`: signs a user in to a wvlet server with the server's identity provider
  * (OAuth device authorization grant), and keeps the tokens under `credentials/` in [[WvletHome]],
  * one pair of files per server: `<host>_<port>.json` (tokens, owner-only) and
  * `<host>_<port>.client.json` (the provider's issuer, client id, and token endpoint, so a refresh
  * needs no discovery).
  *
  * Clients send the OIDC ID token, whose audience is the client id the server accepts.
  */
class ServerLogin(credentialsDir: => String) extends LogSupport:
  import ServerLogin.*

  private def tokenFile(baseUri: String): String =
    s"${credentialsDir}/${credentialKey(baseUri)}.json"

  private def clientFile(baseUri: String): String =
    s"${credentialsDir}/${credentialKey(baseUri)}.client.json"

  // No sign-in has this name, since theirs have a port
  private def lastServerFile: String = s"${credentialsDir}/last-server"

  /** The server of the last sign-in, until the user signs out of it */
  def lastServer: Option[String] = Option
    .when(FileSystem.exists(lastServerFile))(FileSystem.readString(lastServerFile).trim)
    .filter(_.nonEmpty)

  /** How the server at `baseUri` signs users in; None when it has no sign-in */
  def loginConfig(baseUri: String): Option[LoginConfig] =
    val client = Http.client.noRetry.newSyncClient
    try
      val resp = client.send(
        Request(method = HttpMethod.GET, uri = s"${baseUri}${AccessApi.LoginConfigPath}")
      )
      if resp.status.code == 404 then
        None
      else if !resp.status.isSuccessful then
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(s"${baseUri} answered ${resp.status} to the sign-in configuration")
      else
        Some(Weaver.of[LoginConfig].fromJson(resp.contentAsString.getOrElse("{}")))
    catch
      case e: HttpException if e.statusCode.contains(404) =>
        None
    finally
      client.close()

  /**
    * Sign in to the server at `baseUri`: show the code and URL to approve, wait for the approval,
    * and save the tokens. `show` prints the instructions
    */
  def login(baseUri: String, show: String => Unit): WhoAmI = login(
    baseUri,
    show,
    loginConfig(baseUri)
  )

  /** Sign in to a server with this [[loginConfig]] */
  def login(baseUri: String, show: String => Unit, serverConfig: => Option[LoginConfig]): WhoAmI =
    if !LoginCompat.canLogin then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException("wvlet server login needs the JVM or native wvlet CLI")
    val config = serverConfig.getOrElse {
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"${baseUri} has no sign-in (its server.jsonc needs oidcIssuer and oidcClientId); use an " +
            "API key in WVLET_SERVER_TOKEN with --server or WVLET_SERVER_URL, or the profile's token"
        )
    }
    val clientId = config
      .cliClientId
      .orElse(config.clientId)
      .getOrElse(throw StatusCode.INVALID_ARGUMENT.newException(s"${baseUri} names no client"))
    val oauth = LoginCompat.await(OAuthClient.discover(config.issuer, clientId))
    if oauth.deviceAuthorizationEndpoint.isEmpty then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(s"The identity provider ${config.issuer} has no device sign-in")
    // Before the user signs in, since the tokens would be lost
    FileSystem.createDirectoryIfNotExists(credentialsDir)
    val device = LoginCompat.await(oauth.deviceLogin(scopes = config.scopes))
    show(
      device
        .verificationUriComplete
        .map(u => s"Open ${u}\nand check that it shows the code ${device.userCode}")
        .getOrElse(s"Open ${device.verificationUri}\nand enter the code ${device.userCode}")
    )
    val tokens = LoginCompat.await(device.tokens)
    if tokens.idToken.isEmpty then
      throw StatusCode
        .UNAUTHENTICATED
        .newException("The identity provider returned no ID token; is the openid scope allowed?")
    val saved = SavedClient(config.issuer, clientId, oauth.tokenEndpoint)
    FileSystem.writeString(clientFile(baseUri), Weaver.of[SavedClient].toJson(saved))
    storeOf(saved, baseUri).save(tokens)
    val me = whoAmI(baseUri, tokens.idToken)
    FileSystem.writeString(lastServerFile, baseUri)
    me

  end login

  /** Forget the sign-in to `baseUri`. True when one was saved */
  def logout(baseUri: String): Boolean =
    if lastServer.exists(credentialKey(_) == credentialKey(baseUri)) then
      FileSystem.deleteIfExists(lastServerFile)
    val hadTokens = FileSystem.deleteIfExists(tokenFile(baseUri))
    FileSystem.deleteIfExists(clientFile(baseUri)) || hadTokens

  /**
    * The bearer token of the saved sign-in to `baseUri`, refreshed first when it is about to
    * expire; None without a saved sign-in. Fails when the provider refuses the refresh
    */
  def savedToken(baseUri: String): Option[String] = savedClient(baseUri).map { saved =>
    val store = storeOf(saved, baseUri)
    try
      // Refreshes when the access token is about to expire
      LoginCompat.await(store.accessToken)
      val tokens = store.tokens
      tokens.flatMap(_.idToken) match
        case Some(id) if !expiresSoon(id, store.client.clock()) =>
          id
        case _ =>
          // The ID token is what is sent, and it may expire before the access token
          val rt = tokens
            .flatMap(_.refreshToken)
            .getOrElse(throw OAuthException(OAuthException.LoginRequired, "No refresh token"))
          try
            val fresh = LoginCompat.await(store.client.refresh(rt))
            store.save(fresh.copy(refreshToken = fresh.refreshToken.orElse(Some(rt))))
            fresh
              .idToken
              .getOrElse(throw OAuthException(OAuthException.LoginRequired, "No ID token"))
          catch
            // Another process may have used the refresh token just before, and saved new tokens
            case e: OAuthException if e.error == "invalid_grant" =>
              storeOf(saved, baseUri)
                .tokens
                .flatMap(_.idToken)
                .filterNot(expiresSoon(_, store.client.clock()))
                .getOrElse(throw e)
    catch
      case e: OAuthException
          if e.error == OAuthException.LoginRequired || e.error == "invalid_grant" =>
        throw StatusCode
          .UNAUTHENTICATED
          .newException(s"The sign-in to ${baseUri} expired; run wvlet server login again")
    end try
  }

  /**
    * The [[savedToken]] for each request of a long command: it is read once, and again when it is
    * about to expire. When it can't be refreshed, as on Node.js, the requests keep sending the old
    * one, which the server accepts or refuses. Fails like [[savedToken]] on the first read, which
    * is now
    */
  def tokenSource(baseUri: String): () => Option[String] =
    savedToken(baseUri) match
      case None =>
        () => None
      case Some(first) =>
        var token    = first
        var isWarned = false
        val lock     = Object()
        () =>
          lock.synchronized {
            if expiresSoon(token, System.currentTimeMillis()) then
              try
                savedToken(baseUri).foreach(token = _)
              catch
                case NonFatal(e) =>
                  if !isWarned then
                    warn(s"Could not refresh the sign-in to ${baseUri}: ${e.getMessage}")
                  isWarned = true
            Some(token)
          }

  // Whether the JWT's `exp` is within a minute of `nowMillis` (or the token can't be read)
  private def expiresSoon(jwt: String, nowMillis: Long): Boolean =
    try
      val payload = String(Base64.decodeUrl(jwt.split('.')(1)), "UTF-8")
      JSON.parse(payload) match
        case o: JSONObject =>
          o.get("exp") match
            case Some(n: JSONLong) =>
              n.v * 1000 - nowMillis < ExpiryLeewayMillis
            case Some(n: JSONDouble) =>
              n.v * 1000 - nowMillis < ExpiryLeewayMillis
            case _ =>
              false
        case _ =>
          true
    catch
      case _: Exception =>
        true

  /** The caller as the server at `baseUri` sees it */
  def whoAmI(baseUri: String, token: Option[String]): WhoAmI =
    val rpc = FrontendRPC.newRPCSyncClient(
      Http
        .client
        .withBaseUri(baseUri)
        .withRequestFilter(r =>
          token.map(t => r.setHeader("Authorization", s"Bearer ${t}")).getOrElse(r)
        )
        .newSyncClient
    )
    try rpc.AccessApi.whoAmI
    finally rpc.close()

  private def savedClient(baseUri: String): Option[SavedClient] =
    val f = clientFile(baseUri)
    if FileSystem.exists(f) && FileSystem.exists(tokenFile(baseUri)) then
      Some(Weaver.of[SavedClient].fromJson(FileSystem.readString(f)))
    else
      None

  private def storeOf(saved: SavedClient, baseUri: String): TokenStore = OAuthClient(
    clientId = saved.clientId,
    tokenEndpoint = saved.tokenEndpoint
  ).withIssuer(saved.issuer).tokenStore.withFile(tokenFile(baseUri))

end ServerLogin

/** Sign-ins saved under `credentials` in [[WvletHome]] */
object ServerLogin extends ServerLogin(WvletHome.pathOf("credentials")):

  /** The provider's client a saved sign-in refreshes with. Holds no secrets */
  case class SavedClient(issuer: String, clientId: String, tokenEndpoint: String)

  private val ExpiryLeewayMillis: Long = 60_000

  /**
    * The file stem of a server's saved sign-in: `<host>_<port>`, plus the base path when there is
    * one, so servers sharing an origin keep separate sign-ins
    */
  def credentialKey(baseUri: String): String =
    val rest    = baseUri.replaceFirst("^[a-zA-Z]+://", "").takeWhile(_ != '/')
    val defPort =
      if baseUri.toLowerCase.startsWith("https://") then
        "443"
      else
        "80"
    val (h, p) =
      if rest.startsWith("[") && rest.contains(']') then
        val end = rest.indexOf(']')
        (rest.substring(1, end), rest.substring(end + 1).stripPrefix(":"))
      else
        rest.split(":", 2) match
          case Array(h, p) =>
            (h, p)
          case Array(h) =>
            (h, "")
    val port = Option(p).filter(_.nonEmpty).getOrElse(defPort)
    val path = baseUri
      .replaceFirst("^[a-zA-Z]+://", "")
      .dropWhile(_ != '/')
      .takeWhile(c => c != '?' && c != '#')
      .stripSuffix("/")
    s"${h.toLowerCase}_${port}${path}".replaceAll("[^a-zA-Z0-9._-]", "_")

end ServerLogin

/** Waits for sign-in steps; see [[LoginCompatImpl]] */
private[cli] object LoginCompat extends LoginCompatImpl
