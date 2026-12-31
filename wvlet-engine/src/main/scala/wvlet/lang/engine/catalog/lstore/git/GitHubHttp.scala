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
package wvlet.lang.engine.catalog.lstore.git

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.exec.RemoteCall
import wvlet.uni.http.Http
import wvlet.uni.http.HttpChannel
import wvlet.uni.http.HttpClientConfig
import wvlet.uni.http.HttpException
import wvlet.uni.http.HttpMethod
import wvlet.uni.http.Request
import wvlet.uni.http.Response
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.log.LogSupport

/**
  * How [[GitHubHttp]] paces and retries requests. GitHub allows about 80 content-creating requests
  * a minute, so writes are spaced `writeIntervalMillis` apart; a secondary rate limit (403 or 429)
  * waits for its `retry-after` (else `x-ratelimit-reset`, else `defaultWaitMillis`, doubled per
  * retry) and tries again, up to `maxRetries` times
  */
case class GitHubPacing(
    writeIntervalMillis: Long = 750,
    maxRetries: Int = 8,
    defaultWaitMillis: Long = 60_000,
    maxWaitMillis: Long = 15 * 60_000
):
  def withWriteIntervalMillis(ms: Long): GitHubPacing = copy(writeIntervalMillis = ms)
  def withMaxRetries(n: Int): GitHubPacing            = copy(maxRetries = n)
  def withDefaultWaitMillis(ms: Long): GitHubPacing   = copy(defaultWaitMillis = ms)
  def withMaxWaitMillis(ms: Long): GitHubPacing       = copy(maxWaitMillis = ms)

/**
  * Requests to the GitHub API or a Git LFS server. Credentials go only in the `Authorization`
  * header and never into a message: errors name the method, the URL, and the status
  */
class GitHubHttp(
    authorization: Option[String],
    pacing: GitHubPacing = GitHubPacing(),
    sleep: Long => Unit = RemoteCall.pause
) extends LogSupport:
  private val config: HttpClientConfig        = Http.client.noFollowRedirects.noRetry
  private lazy val channel: HttpChannel       = config.channelFactory.newChannel
  private var lastWrite: Long                 = 0L
  private val MaxRedirects                    = 5
  private def now(): Long                     = System.currentTimeMillis()
  private def isWrite(m: HttpMethod): Boolean = m != HttpMethod.GET && m != HttpMethod.HEAD

  private def pace(): Unit =
    if pacing.writeIntervalMillis > 0 then
      val wait = synchronized {
        val at = (lastWrite + pacing.writeIntervalMillis).max(now())
        lastWrite = at
        at - now()
      }
      if wait > 0 then
        sleep(wait)

  /** Whether `r` asks the caller to slow down: GitHub's secondary rate limits */
  private def isRateLimited(r: Response): Boolean =
    r.statusCode == 429 ||
      r.statusCode == 403 && (
        r.header("Retry-After").isDefined || r.header("X-RateLimit-Remaining").contains("0") ||
          r.contentAsString.exists(_.toLowerCase.contains("rate limit"))
      )

  private def waitOf(r: Response, attempt: Int): Long =
    val retryAfter = r.header("Retry-After").flatMap(_.trim.toLongOption).map(_ * 1000)
    val reset      = r
      .header("X-RateLimit-Reset")
      .flatMap(_.trim.toLongOption)
      .filter(_ => r.header("X-RateLimit-Remaining").contains("0"))
      .map(t => t * 1000 - now() + 1000)
    retryAfter
      .orElse(reset)
      .getOrElse(pacing.defaultWaitMillis << attempt.min(10))
      .max(0L)
      .min(pacing.maxWaitMillis)

  private def isTransient(status: Int): Boolean =
    status == 500 || status == 502 || status == 503 || status == 504

  /**
    * Sends a request, pacing writes and waiting out rate limits and transient failures. Answers
    * with any other status are returned, for the caller to read
    */
  def send(
      method: HttpMethod,
      url: String,
      body: Option[Array[Byte]] = None,
      headers: Seq[(String, String)] = Nil,
      contentType: String = "application/json",
      authorize: Boolean = true
  ): Response =
    // `trusted`: no redirect has left the origin of `url` yet, so its credentials still go along
    def attempt(n: Int, target: String, redirects: Int, trusted: Boolean): Response =
      if isWrite(method) then
        pace()
      val base =
        val r = Request(method, target)
        body.fold(r)(b => r.withBytesContent(b).setHeader("Content-Type", contentType))
      val withAuth =
        if authorize && trusted then
          authorization.fold(base)(a => base.setHeader("Authorization", a))
        else
          base
      val req =
        headers
          .filter(h => trusted || !GitHubHttp.isCredential(h._1))
          .foldLeft(withAuth)((r, h) => r.setHeader(h._1, h._2))
      val response =
        try
          Right(channel.send(req, config))
        catch
          case e: java.io.IOException =>
            Left(e)
          case e: HttpException if e.isRetryable =>
            Left(e)
      response match
        case Right(r) if isRateLimited(r) && n < pacing.maxRetries =>
          val w = waitOf(r, n)
          warn(
            s"${method} ${GitHubHttp.shown(target)}: rate limited (HTTP ${r
                .statusCode}), waiting ${w} ms"
          )
          sleep(w)
          attempt(n + 1, target, redirects, trusted)
        case Right(r) if isTransient(r.statusCode) && n < pacing.maxRetries.min(4) =>
          sleep(1000L << n)
          attempt(n + 1, target, redirects, trusted)
        case Right(r)
            if (
              r.statusCode == 301 || r.statusCode == 302 || r.statusCode == 307 ||
                r.statusCode == 308
            ) && r.location.isDefined && redirects < MaxRedirects =>
          val next = GitHubHttp.resolve(target, r.location.get)
          // Credentials stay with the host they were given for
          attempt(
            n,
            next,
            redirects + 1,
            trusted && GitHubHttp.originOf(next) == GitHubHttp.originOf(target)
          )
        case Right(r) =>
          r
        case Left(e) if n < pacing.maxRetries.min(4) =>
          sleep(1000L << n)
          attempt(n + 1, target, redirects, trusted)
        case Left(e) =>
          throw StatusCode
            .UNEXPECTED_STATE
            .newException(
              s"${method} ${GitHubHttp.shown(target)} failed: ${Option(e.getMessage).getOrElse(
                  e.toString
                )}",
              e
            )
      end match
    end attempt
    attempt(0, url, 0, trusted = true)

  end send

  /** Sends a JSON body and reads a JSON answer, throwing on any status but 2xx */
  def json(method: HttpMethod, url: String, body: Option[JSONValue] = None): JSONObject =
    val r = send(method, url, body.map(_.toJSON.getBytes(java.nio.charset.StandardCharsets.UTF_8)))
    if !r.isSuccessful then
      throw GitHubHttp.failure(method, url, r)
    GitHubHttp.parseObject(r)

end GitHubHttp

object GitHubHttp:
  private def isCredential(header: String): Boolean =
    header.equalsIgnoreCase("Authorization") || header.equalsIgnoreCase("Cookie")

  /** `Bearer <token>`, for the GitHub API */
  def bearer(token: String): String = s"Bearer ${token}"

  /** Basic credentials, as git sends them to an LFS server */
  def basic(user: String, password: String): String =
    val b = java
      .util
      .Base64
      .getEncoder
      .encodeToString(s"${user}:${password}".getBytes(java.nio.charset.StandardCharsets.UTF_8))
    s"Basic ${b}"

  /** The host (and port) of `url`, lower-cased */
  def hostOf(url: String): String =
    val s    = url.indexOf("://")
    val rest =
      if s < 0 then
        url
      else
        url.substring(s + 3)
    val end = rest.indexWhere(c => c == '/' || c == '?' || c == '#')
    (
      if end < 0 then
        rest
      else
        rest.substring(0, end)
    ).split('@').last.toLowerCase

  /** The scheme, host, and port of `url`: where credentials may go */
  def originOf(url: String): String =
    val s      = url.indexOf("://")
    val scheme =
      if s < 0 then
        ""
      else
        url.substring(0, s).toLowerCase
    s"${scheme}://${hostOf(url)}"

  /** `url` as messages show it: no credentials, and no query, which may hold a signature */
  def shown(url: String): String = GitRemote.redact(url.takeWhile(c => c != '?' && c != '#'))

  private[git] def resolve(base: String, location: String): String =
    if location.contains("://") then
      location
    else if location.startsWith("/") then
      val s = base.indexOf("://")
      base.substring(0, s + 3) + hostOf(base) + location
    else
      base.substring(0, base.lastIndexOf('/') + 1) + location

  /** The JSON object of a successful answer */
  def parseObject(r: Response): JSONObject =
    JSON.parse(r.contentAsString.getOrElse("{}")) match
      case o: JSONObject =>
        o
      case _ =>
        throw StatusCode.UNEXPECTED_STATE.newException("Expected a JSON object in the answer")

  /** The error of a failed answer, with the server's message when it gives one */
  def failure(method: HttpMethod, url: String, r: Response): Exception =
    val message = messageOf(r).fold("")(m => s": ${m}")
    val code    =
      r.statusCode match
        case 401 =>
          StatusCode.UNAUTHENTICATED
        case 403 | 404 =>
          // GitHub answers 404 for a private repository the token can't see
          StatusCode.PERMISSION_DENIED
        case _ =>
          StatusCode.UNEXPECTED_STATE
    code.newException(s"${method} ${shown(url)} failed with HTTP ${r.statusCode}${message}")

  /** The `message` of an answer that has one, as GitHub's errors do */
  def messageOf(r: Response): Option[String] = r
    .contentAsString
    .flatMap(s =>
      try
        JSON.parse(s) match
          case o: JSONObject =>
            o.get("message")
              .collect { case JSON.JSONString(m) =>
                m
              }
          case _ =>
            None
      catch
        case _: Exception =>
          None
    )

end GitHubHttp
