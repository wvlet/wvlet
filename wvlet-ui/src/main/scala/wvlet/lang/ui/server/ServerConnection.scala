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
package wvlet.lang.ui.server

import org.scalajs.dom
import wvlet.lang.api.v1.access.AccessApi
import wvlet.lang.api.v1.access.AccessApi.LoginConfig
import wvlet.lang.api.v1.access.AccessApi.WhoAmI
import wvlet.lang.api.v1.frontend.FrontendRPC
import wvlet.lang.api.v1.frontend.FrontendRPC.RPCAsyncClient
import wvlet.uni.auth.BrowserLogin
import wvlet.uni.auth.OAuthClient
import wvlet.uni.auth.OAuthTokens
import wvlet.uni.http.Http
import wvlet.uni.http.HttpException
import wvlet.uni.http.ServiceException
import wvlet.uni.http.ServiceStatus
import wvlet.uni.rx.Rx
import wvlet.uni.rx.RxVar

import scala.scalajs.concurrent.JSExecutionContext.Implicits.queue
import scala.scalajs.js
import scala.util.Try

/**
  * The RPC client of the server UI, and who is signed in.
  *
  * A server with browser sign-in (`oidcClientId`) publishes its [[LoginConfig]]; then the UI signs
  * in with the identity provider (authorization code with PKCE) and sends the OIDC ID token.
  * Otherwise, or with "Use a token", the first rejected call sets [[needsToken]] and the UI asks
  * for a token (the server's `WVLET_SERVER_TOKEN` or an API key). Tokens stay in the tab's session
  * storage, so they last until the tab closes.
  */
class ServerConnection:
  import ServerConnection.*

  private var token: Option[String] = stored(TokenKey)

  private var client: RPCAsyncClient = newClient(token)

  private var expiryTimer: Option[js.timers.SetTimeoutHandle] = None

  // The client whose token a call is checking
  private var checking: Option[RPCAsyncClient] = None

  /** Whether the server rejects the current token, or needs one */
  val needsToken: RxVar[Boolean] = Rx.variable(false)

  /** How this server signs in users, once known; None when it has no browser sign-in */
  val loginConfig: RxVar[Option[LoginConfig]] = Rx.variable(None)

  /** The caller as the server sees it, after a successful call */
  val identity: RxVar[Option[WhoAmI]] = Rx.variable(None)

  /** Counts token changes, so views re-read what the new caller may see */
  val session: RxVar[Int] = Rx.variable(0)

  /**
    * The answer of a call made now, its reply or its error, unless another caller has signed in
    * since, who may not see it
    */
  def forCaller[A](call: Rx[A]): Rx[A] =
    val caller = session.get
    call
      .filter(_ => session.get == caller)
      .recoverWith {
        case _: Throwable if session.get != caller =>
          Rx.empty
      }

  /** An error of the last sign-in attempt */
  val signInError: RxVar[Option[String]] = Rx.variable(None)

  /** The current client; it changes when the token changes */
  def rpc: RPCAsyncClient = client

  def hasToken: Boolean = token.nonEmpty

  /** Whether the token came from browser sign-in */
  def signedInWithProvider: Boolean = stored(KindKey).contains(ProviderKind)

  /**
    * Read the server's sign-in configuration and finish a sign-in when the identity provider has
    * just sent the page back. Called once at start
    */
  def start(): Unit = fetchLoginConfig { config =>
    loginConfig := config
    config.flatMap(_.clientId) match
      case Some(clientId) if BrowserLogin.isCallback =>
        completeSignIn(config.get.issuer, clientId)
      case _ =>
        scheduleRenewal()
        loadIdentity()
  }

  /** Use `t` (the server token or an API key) as the bearer token of later calls */
  def setToken(t: String): Unit =
    removeStored(RefreshKey)
    removeStored(KindKey)
    cancelRenewal()
    useToken(Some(t.trim).filter(_.nonEmpty), newCaller = true)

  /**
    * Send the page to the identity provider. The current screen is kept, since the provider returns
    * to the UI's address only
    */
  def signIn(): Unit = loginConfig
    .get
    .foreach { c =>
      c.clientId
        .foreach { clientId =>
          signInError := None
          OAuthClient
            .discover(c.issuer, clientId)
            .map { oauth =>
              setStored(ReturnKey, dom.window.location.hash)
              BrowserLogin.start(oauth, redirectUri, c.scopes)
            }
            .recover { case e: Throwable =>
              signInError := Some(s"Could not reach the identity provider: ${message(e)}")
            }
            .run()
        }
    }

  /** Forget the token; the UI asks to sign in again */
  def signOut(): Unit =
    removeStored(RefreshKey)
    removeStored(KindKey)
    cancelRenewal()
    useToken(None, newCaller = true)
    identity   := None
    needsToken := true

  /** The message of a failed call, asking for a token when the server rejects the current one */
  def errorMessage(e: Throwable): String =
    e match
      case _ if isRejected(e) =>
        // The call may have been sent before the token changed
        if !needsToken.get then
          loadIdentity()
        "The server requires a token"
      case s: ServiceException =>
        Option(s.message).filter(_.nonEmpty).getOrElse(s.status.toString)
      // The browser client reports an RPC error as an HTTP error carrying the JSON body
      case h: HttpException =>
        h.response.flatMap(_.contentAsString).flatMap(rpcErrorMessage).getOrElse(message(h))
      case other =>
        message(other)

  /** Read who the caller is; a server that rejects the token asks for one */
  def loadIdentity(): Unit =
    val asked                            = client
    def ifCurrent(update: => Unit): Unit =
      if checking.contains(asked) then
        checking = None
      if asked eq client then
        update
    if !checking.contains(asked) then
      checking = Some(asked)
      asked
        .AccessApi
        .whoAmI
        .map(w => ifCurrent(identity := Some(w)))
        .recover { case e: Throwable =>
          ifCurrent {
            if isRejected(e) then
              needsToken := true
          }
        }
        .run()

  private def completeSignIn(issuer: String, clientId: String): Unit = OAuthClient
    .discover(issuer, clientId)
    .flatMap(oauth => BrowserLogin.complete(oauth))
    .map { tokens =>
      saveTokens(tokens)
      stored(ReturnKey).foreach { h =>
        removeStored(ReturnKey)
        if h.nonEmpty && h != dom.window.location.hash then
          dom.window.location.hash = h
      }
    }
    .recover { case e: Throwable =>
      signInError := Some(s"Sign-in failed: ${message(e)}")
      needsToken  := true
    }
    .run()

  // A refresh keeps the caller, so open views keep their state
  private def saveTokens(tokens: OAuthTokens, newCaller: Boolean = true): Unit =
    tokens.idToken match
      case Some(id) =>
        tokens.refreshToken.orElse(stored(RefreshKey)) match
          case Some(r) =>
            setStored(RefreshKey, r)
          case None =>
            removeStored(RefreshKey)
        setStored(KindKey, ProviderKind)
        setStored(ArrivedKey, js.Date.now().toLong.toString)
        useToken(Some(id), newCaller)
        scheduleRenewal()
        loadIdentity()
      case None =>
        signInError := Some("The identity provider returned no ID token")
        needsToken  := true

  /**
    * Renew the ID token before it expires: with the refresh token when there is one, else by
    * signing in again, which an identity provider session usually completes without a prompt
    */
  private def cancelRenewal(): Unit =
    expiryTimer.foreach(js.timers.clearTimeout)
    expiryTimer = None

  private def scheduleRenewal(): Unit =
    cancelRenewal()
    if signedInWithProvider then
      for
        t   <- token
        exp <- expiresAtMillis(t)
      do
        val now     = js.Date.now().toLong
        val arrived = stored(ArrivedKey).flatMap(_.toLongOption).getOrElse(now)
        val life    = exp - claimMillis(t, "iat").getOrElse(arrived)
        val wait    = renewalWaitMillis(life, now - arrived)
        expiryTimer = Some(
          js.timers
            .setTimeout(wait.toDouble) {
              if wait < MaxWaitMillis then
                renew()
              else
                scheduleRenewal()
            }
        )

  private def renew(): Unit =
    if signedInWithProvider then
      renewSignIn()

  private def renewSignIn(): Unit =
    (loginConfig.get, stored(RefreshKey)) match
      case (Some(c), Some(refresh)) if c.clientId.nonEmpty =>
        OAuthClient
          .discover(c.issuer, c.clientId.get)
          .flatMap(_.refresh(refresh))
          .map { t =>
            // A provider may leave the ID token out of a refresh
            if t.idToken.isDefined then
              saveTokens(t, newCaller = false)
            else
              signIn()
          }
          .recover { case _: Throwable =>
            signIn()
          }
          .run()
      case (Some(c), _) if c.clientId.nonEmpty =>
        signIn()
      case _ =>
        needsToken := true

  private def useToken(t: Option[String], newCaller: Boolean): Unit =
    token = t
    t match
      case Some(v) =>
        setStored(TokenKey, v)
      case None =>
        removeStored(TokenKey)
    client = newClient(token)
    needsToken := false
    if newCaller then
      session := session.get + 1

  private def fetchLoginConfig(f: Option[LoginConfig] => Unit): Unit = dom
    .fetch(AccessApi.LoginConfigPath)
    .toFuture
    .flatMap { resp =>
      if resp.ok then
        resp.text().toFuture.map(t => parseLoginConfig(t))
      else
        scala.concurrent.Future.successful(None)
    }
    .recover { case _: Throwable =>
      None
    }
    .foreach(f)

  private def newClient(t: Option[String]): RPCAsyncClient = FrontendRPC.newRPCAsyncClient(
    Http
      .client
      .withRequestFilter(req =>
        t.map(v => req.setHeader("Authorization", s"Bearer ${v}")).getOrElse(req)
      )
      .newAsyncClient
  )

end ServerConnection

object ServerConnection:
  private val TokenKey        = "wvlet.server.token"
  private val RefreshKey      = "wvlet.server.refresh"
  private val KindKey         = "wvlet.server.token-kind"
  private val ReturnKey       = "wvlet.server.return"
  private val ProviderKind    = "oidc"
  private val ArrivedKey      = "wvlet.server.token-arrived"
  private val RenewLeadMillis = 60_000L
  private val MinWaitMillis   = 5_000L
  // Browsers fire a timer of over 2^31 ms at once
  private[server] val MaxWaitMillis = 24 * 60 * 60 * 1000L

  /**
    * How long to wait before renewing a token that lives for `lifeMillis` and arrived `ageMillis`
    * ago: until a minute before its end, or half its life for a short one. The life is that of the
    * provider's clock and the age that of the browser's, which may differ
    */
  private[server] def renewalWaitMillis(lifeMillis: Long, ageMillis: Long): Long =
    val lead = RenewLeadMillis.min(lifeMillis / 2)
    // Not over and over for tokens that are dead on arrival, but at once for an old one
    val atLeast =
      if ageMillis < MinWaitMillis then
        MinWaitMillis
      else
        0L
    (lifeMillis - lead - ageMillis).max(atLeast).min(MaxWaitMillis)

  private def isRejected(e: Throwable): Boolean = isStatus(
    e,
    ServiceStatus.UNAUTHENTICATED_U13,
    401
  )

  /** Whether the server has nothing by the id of a call, or doesn't show it to the caller */
  def isNotFound(e: Throwable): Boolean = isStatus(e, ServiceStatus.NOT_FOUND_U5, 404)

  private def isStatus(e: Throwable, status: ServiceStatus, httpStatus: Int): Boolean =
    e match
      case s: ServiceException =>
        s.status == status
      // The browser client reports an RPC error as an HTTP error carrying the JSON body
      case h: HttpException =>
        h.response.exists(_.statusCode == httpStatus)
      case _ =>
        false

  /** The UI's own address, registered at the provider as the redirect URI */
  def redirectUri: String =
    val loc = dom.window.location
    s"${loc.origin}${loc.pathname}"

  private def stored(key: String): Option[String] = Try(
    Option(dom.window.sessionStorage.getItem(key))
  ).toOption.flatten.filter(_.nonEmpty)

  private def setStored(key: String, value: String): Unit = Try(
    dom.window.sessionStorage.setItem(key, value)
  )

  private def removeStored(key: String): Unit = Try(dom.window.sessionStorage.removeItem(key))

  private def message(e: Throwable): String = Option(e.getMessage).getOrElse(
    e.getClass.getSimpleName
  )

  /** The `exp` claim of a JWT in epoch milliseconds; None when `jwt` is not one */
  def expiresAtMillis(jwt: String): Option[Long] = claimMillis(jwt, "exp")

  // A time claim of a JWT, which is in seconds
  private def claimMillis(jwt: String, name: String): Option[Long] = jwt
    .split('.')
    .lift(1)
    .flatMap { part =>
      Try {
        val b64    = part.replace('-', '+').replace('_', '/')
        val padded = b64 + "=" * ((4 - b64.length % 4) % 4)
        val json   = js.Dynamic.global.atob(padded).asInstanceOf[String]
        val time   = js.JSON.parse(json).asInstanceOf[js.Dynamic].selectDynamic(name)
        Option.when(!js.isUndefined(time) && time != null)(time.asInstanceOf[Double].toLong * 1000L)
      }.toOption.flatten
    }

  /** The `message` of an RPC error body, e.g. `{"code":…,"message":"…"}` */
  def rpcErrorMessage(body: String): Option[String] =
    Try {
      val m = js.JSON.parse(body).asInstanceOf[js.Dynamic].message
      Option.when(!js.isUndefined(m) && m != null)(m.toString).filter(_.nonEmpty)
    }.toOption.flatten

  /** Parse the server's [[LoginConfig]] JSON */
  def parseLoginConfig(json: String): Option[LoginConfig] =
    Try {
      val d                                 = js.JSON.parse(json).asInstanceOf[js.Dynamic]
      def str(name: String): Option[String] =
        val v = d.selectDynamic(name)
        if js.isUndefined(v) || v == null then
          None
        else
          Some(v.toString).filter(_.nonEmpty)
      val scopes = d.scopes.asInstanceOf[js.UndefOr[js.Array[String]]].toOption.map(_.toList)
      LoginConfig(
        issuer = str("issuer").get,
        clientId = str("clientId"),
        cliClientId = str("cliClientId"),
        scopes = scopes.getOrElse(LoginConfig(issuer = "").scopes)
      )
    }.toOption

end ServerConnection
