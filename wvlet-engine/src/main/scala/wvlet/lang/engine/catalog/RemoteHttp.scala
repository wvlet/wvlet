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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.lang.compiler.remote.RemoteLocation
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.exec.RemoteCall
import wvlet.lang.engine.exec.RemoteTooLargeException
import wvlet.lang.lstore.NewFilePut
import wvlet.uni.cloud.CloudErrorCode
import wvlet.uni.cloud.CloudException
import wvlet.uni.cloud.parquet.ParquetException
import wvlet.uni.cloud.storage.AzureConfig
import wvlet.uni.cloud.storage.GcsConfig
import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.S3Config
import wvlet.uni.cloud.storage.StorageErrorCode
import wvlet.uni.http.Http
import wvlet.uni.http.HttpAsyncChannel
import wvlet.uni.http.HttpChannel
import wvlet.uni.http.HttpChannelFactory
import wvlet.uni.http.HttpClientConfig
import wvlet.uni.http.HttpException
import wvlet.uni.http.HttpExceptionClassifier
import wvlet.uni.http.HttpMethod
import wvlet.uni.http.Request
import wvlet.uni.http.Response
import wvlet.uni.rx.Rx

import java.util.concurrent.TimeUnit

/** One version of a remote object: every read of a query must find it unchanged */
case class ObjectVersion(size: Long, etag: Option[String], lastModified: Option[String]):
  /** Whether a later version can be told from this one, also when it has the same size */
  def isPinned: Boolean = etag.isDefined || lastModified.isDefined

  /** The ETag, when it is a strong one: equal ones promise equal bytes */
  val strongETag: Option[String] = etag.filter(e =>
    e.length > 2 && e.startsWith("\"") && e.endsWith("\"")
  )

  /** Whether the answer `r` to a read comes from another version, as far as its headers tell */
  def differsFrom(r: Response): Boolean =
    def weak(e: String) = e.stripPrefix("W/")
    val other           = r.header("ETag")
    val otherETag       =
      // An answer without the ETag can't be told to be of the version
      strongETag.isDefined && other.isEmpty ||
        etag.zip(other).exists((a, b) => a != b && (strongETag.isDefined || weak(a) != weak(b)))
    val otherTime =
      strongETag.isEmpty && lastModified.zip(r.header("Last-Modified")).exists((a, b) => a != b)
    val otherSize = RemoteHttp.contentRange(r).flatMap(_._2).exists(_ != size)
    otherETag || otherTime || otherSize

/**
  * HTTP requests to remote files, without uni's client on top of the channel: a redirect is
  * followed only where the [[RemoteAccess]] policy allows it, and no message quotes a URL's query
  * string, a response body, or a header.
  */
private[catalog] object RemoteHttp:
  private val MaxAttempts  = 4
  private val MaxRedirects = 5

  /** A server that doesn't say it answers ranges sends files up to this size whole */
  private val MaxWholeFile = 64L * 1024 * 1024

  private val noBody: Response => Option[Int] = _ => None

  lazy val config: HttpClientConfig     = Http.client.noFollowRedirects.noRetry
  private lazy val channel: HttpChannel = config.channelFactory.newChannel

  /**
    * `base` for a store that uni opens, sending a GET or HEAD again after the I/O errors that uni
    * takes as final, such as a closed connection. After the last attempt the error itself is
    * raised. A write that failed may have landed, so uni's own rules decide about it, except for
    * the new files of [[newFilePut]]
    */
  def retryingReads(base: HttpClientConfig): HttpClientConfig =
    resending(base)(r => r.method == HttpMethod.GET || r.method == HttpMethod.HEAD)

  /**
    * `base`, sending a plain PUT again after the same errors if `isNew` tells from the request's
    * URL that only this request writes the file. For stores whose puts Wvlet doesn't send itself:
    * others use [[newFilePut]]. A conditional put, and a part of a multipart upload, are sent once
    */
  def retryingNewFiles(base: HttpClientConfig)(isNew: String => Boolean): HttpClientConfig =
    resending(base)(r => isPlainPut(r) && isNew(r.uri))

  private def isPlainPut(r: Request): Boolean =
    r.method == HttpMethod.PUT && !r.uri.contains('?') && r.queryParams.isEmpty &&
      Seq("If-None-Match", "If-Match").forall(r.header(_).isEmpty)

  /** Sends the put of a new file again after a lost connection, as reads are */
  val newFilePut: NewFilePut =
    new NewFilePut:
      override def apply(put: () => Unit): Unit =
        resendingLost(mayResend = true, isWrite = true)(put())

  /**
    * One channel of the default factory for all stores, so that a query uses the connections that
    * earlier ones opened. Closing it does nothing
    */
  private[catalog] def channelOf(factory: HttpChannelFactory): HttpChannel =
    if factory eq config.channelFactory then
      shared
    else
      factory.newChannel

  private lazy val shared: HttpChannel =
    new HttpChannel:
      override def send(request: Request, config: HttpClientConfig): Response = channel.send(
        request,
        config
      )
      override def close(): Unit = ()

  private def resending(base: HttpClientConfig)(mayResend: Request => Boolean): HttpClientConfig =
    val factory = base.channelFactory
    base.withChannelFactory(
      new HttpChannelFactory:
        override def newChannel: HttpChannel           = Resending(channelOf(factory), mayResend)
        override def newAsyncChannel: HttpAsyncChannel = AsyncResending(
          factory.newAsyncChannel,
          mayResend
        )
    )

  /** The store of `scheme`, whose requests are sent as [[retryingReads]] says */
  private[engine] def openStore(
      scheme: String,
      s3: => S3Config,
      gcs: => GcsConfig,
      azure: => AzureConfig
  ): ObjectStore =
    scheme match
      case "s3" =>
        ObjectStore.s3(s3.withHttpClient(retryingReads(s3.httpClient)))
      case "gs" =>
        ObjectStore.gcs(gcs.withHttpClient(retryingReads(gcs.httpClient)))
      case _ =>
        ObjectStore.azure(azure.withHttpClient(retryingReads(azure.httpClient)))

  // Not after a refused certificate, which stays refused, or a timeout, which was a long wait
  private val finalErrors = Seq("javax.net.ssl.", "java.net.http.HttpTimeoutException")

  /**
    * Whether `e`, or what an async client wrapped in it, lost a request that uni won't send again
    */
  private def isLost(e: Throwable): Boolean =
    val cause =
      e match
        case io: java.io.IOException =>
          io
        case _ =>
          e.getCause
    cause.isInstanceOf[java.io.IOException] &&
    !HttpExceptionClassifier.classifyExecutionFailure(e).isRetryable &&
    !finalErrors.exists(cause.getClass.getName.startsWith)

  /**
    * Send, and with `mayResend` again after lost connections. A cancelled query sends no write
    * again, but a read: a commit whose answer was lost is read back
    */
  private def resendingLost[A](mayResend: Boolean, isWrite: Boolean)(send: => A): A =
    def checkQuery(): Unit =
      if isWrite then
        QueryToken.check()
    def attempt(n: Int): A =
      try
        send
      catch
        case e: Exception if mayResend && n + 1 < MaxAttempts && isLost(e) =>
          checkQuery()
          RemoteCall.pause(100L << n)
          checkQuery()
          attempt(n + 1)
    attempt(0)

  private class Resending(channel: HttpChannel, mayResend: Request => Boolean) extends HttpChannel:
    override def send(request: Request, config: HttpClientConfig): Response =
      resendingLost(mayResend(request), isWrite = request.method == HttpMethod.PUT)(
        channel.send(request, config)
      )

    override def close(): Unit = channel.close()

  private class AsyncResending(channel: HttpAsyncChannel, mayResend: Request => Boolean)
      extends HttpAsyncChannel:
    override def send(request: Request, config: HttpClientConfig): Rx[Response] =
      def attempt(n: Int): Rx[Response] = channel
        .send(request, config)
        .recoverWith {
          case e: Exception if n + 1 < MaxAttempts && mayResend(request) && isLost(e) =>
            Rx.delay(100L << n, TimeUnit.MILLISECONDS).flatMap(_ => attempt(n + 1))
        }
      attempt(0)

    override def sendStreaming(request: Request, config: HttpClientConfig): Rx[Array[Byte]] =
      channel.sendStreaming(request, config)

    override def sendStreaming(
        request: Request,
        config: HttpClientConfig,
        onResponse: Response => Unit
    ): Rx[Array[Byte]] = channel.sendStreaming(request, config, onResponse)

    override def close(): Unit = channel.close()

  end AsyncResending

  private def isTransient(status: Int): Boolean =
    status == 408 || status == 429 || status == 500 || status == 502 || status == 503 ||
      status == 504

  /**
    * Send `req` of an S3 store, whose errors are told by their bodies. A body is read whole, so
    * only the configured endpoint is asked this way
    */
  def send(req: Request): Response = retrying(channel.send(req, config))

  /**
    * Send `req`, which completes an upload. After an attempt whose answer was lost, an upload that
    * is gone was completed by that attempt, so it isn't an error
    */
  def sendCompletion(req: Request): Response =
    var attempts = 0
    val r        = retrying {
      attempts += 1
      channel.send(req, config)
    }
    if attempts > 1 && r.statusCode == 404 && r.contentAsString.exists(_.contains("NoSuchUpload"))
    then
      Response.ok
    else
      r

  /** Send once or, after transient failures, up to [[MaxAttempts]] times */
  private def retrying(send: => Response): Response =
    def attempt(n: Int): Response =
      def again(): Response =
        RemoteCall.pause(100L << n)
        attempt(n + 1)
      val last   = n + 1 >= MaxAttempts
      val result =
        try
          Right(send)
        catch
          case e: java.io.IOException =>
            Left(e)
          case e: HttpException if e.isRetryable =>
            Left(e)
      result match
        case Right(r) if isTransient(r.statusCode) && !last =>
          again()
        case Right(r) =>
          r
        case Left(_) if !last =>
          again()
        case Left(e) =>
          throw e
    attempt(0)

  /**
    * Send a request to `from`, following redirects that the process's policy, and `within`, allow;
    * the answer and its origin
    */
  def follow(
      from: RemoteLocation,
      method: HttpMethod,
      headers: Seq[(String, String)],
      bodyLimit: Response => Option[Int],
      onBytes: Int => Unit = _ => (),
      within: RemoteAccessPolicy = RemoteAccessPolicy.Open
  ): (Response, RemoteLocation) =
    def hop(l: RemoteLocation, redirects: Int): (Response, RemoteLocation) =
      RemoteAccess.check(l)
      RemoteAccess.check(l, within)
      RemoteAccess.check(l, RemoteAccess.within(from))
      val req =
        headers.foldLeft(Request(method, l.url).setHeader("Accept-Encoding", "identity"))((r, h) =>
          r.setHeader(h._1, h._2)
        )
      val resp = retrying(RemoteCall.request(req, config, bodyLimit, onBytes))
      resp.statusCode match
        case 301 | 302 | 303 | 307 | 308 =>
          if redirects >= MaxRedirects then
            throw StatusCode
              .QUERY_EXECUTION_FAILURE
              .newException(s"Too many redirects from ${from}")
          val target = resp
            .header("Location")
            .getOrElse(throw failed(from, s"HTTP ${resp.statusCode} without a location"))
          hop(l.redirectTo(target), redirects + 1)
        case _ =>
          (resp, l)
    hop(from, 0)

  end follow

  def rangeHeader(offset: Long, length: Int): String = s"bytes=${offset}-${offset + length - 1}"

  /** The first byte and the total size, if given, in `Content-Range: bytes 0-9/100` */
  def contentRange(r: Response): Option[(Long, Option[Long])] = r
    .header("Content-Range")
    .flatMap { v =>
      v.trim.toLowerCase.stripPrefix("bytes").trim.split("[-/]") match
        case Array(first, _, total) =>
          first.trim.toLongOption.map(f => (f, total.trim.toLongOption))
        case _ =>
          None
    }

  /** The current version of `loc`, and where its redirects lead */
  def probe(
      loc: RemoteLocation,
      within: RemoteAccessPolicy = RemoteAccessPolicy.Open
  ): (ObjectVersion, RemoteLocation) =
    val (head, at) = follow(
      loc,
      HttpMethod.HEAD,
      Nil,
      // Where a body is encoded, it is opened even if there is none
      r => Option.when(!isEncoded(r))(0),
      within = within
    )
    def version(r: Response, size: Long) = ObjectVersion(
      size,
      r.header("ETag"),
      r.header("Last-Modified")
    )
    val size = head
      .header("Content-Length")
      .flatMap(_.trim.toLongOption)
      .filter(_ => head.isSuccessful)
    size match
      case Some(n) if !isEncoded(head) =>
        val ranges = head.header("Accept-Ranges").map(_.trim.toLowerCase)
        if ranges.contains("none") || ranges.isEmpty && n > MaxWholeFile then
          throw noRanges(loc)
        (version(head, n), at)
      // The size is unknown, or HEAD isn't answered (a URL may be good for GET only)
      case _ if head.isSuccessful || Set(400, 401, 403, 405, 501)(head.statusCode) =>
        val (r, at) = (
          try
            follow(loc, HttpMethod.GET, Seq("Range" -> "bytes=0-0"), noBody, within = within)
          catch
            case _: RemoteTooLargeException =>
              throw noRanges(loc)
        )
        if !r.isSuccessful then
          throw status(loc, r.statusCode)
        contentRange(r) match
          case Some((0, Some(total))) if r.statusCode == 206 =>
            (version(r, total), at)
          case _ =>
            throw noRanges(loc)
      case _ =>
        throw status(loc, head.statusCode)

  end probe

  private def isEncoded(r: Response): Boolean = r
    .header("Content-Encoding")
    .exists(e => !e.equalsIgnoreCase("identity"))

  /**
    * How much of the answer to a ranged GET is read: the range, or the file of a server that
    * ignores ranges, if it is small
    */
  def rangeLimit(loc: RemoteLocation, version: ObjectVersion, length: Int)(
      r: Response
  ): Option[Int] =
    if r.isSuccessful && version.differsFrom(r) then
      throw changed(loc)
    else if r.statusCode == 206 then
      Some(length)
    else if version.size <= math.min(MaxWholeFile, RemoteCall.maxWholeFileBytes.toLong) then
      Some(version.size.toInt)
    else
      None

  /** A ranged GET of `version`, following redirects */
  def range(
      from: RemoteLocation,
      version: ObjectVersion,
      offset: Long,
      length: Int,
      within: RemoteAccessPolicy = RemoteAccessPolicy.Open
  ): (Response, RemoteLocation) =
    val headers =
      Seq("Range" -> rangeHeader(offset, length)) ++ version.strongETag.map("If-Match" -> _)
    try
      follow(from, HttpMethod.GET, headers, rangeLimit(from, version, length), within = within)
    catch
      case _: RemoteTooLargeException =>
        throw failed(from, s"asked for ${length} bytes at ${offset}, but got more")

  /**
    * The whole file at `loc`, which needs no range requests
    *
    * @param what
    *   what the file is, for the error of one larger than `max`
    */
  def download(
      loc: RemoteLocation,
      max: Int,
      onBytes: Int => Unit,
      what: String = TextFile,
      within: RemoteAccessPolicy = RemoteAccessPolicy.Open
  ): Array[Byte] =
    val (r, _) =
      try
        follow(
          loc,
          HttpMethod.GET,
          Nil,
          r =>
            if r.isSuccessful && isEncoded(r) then
              throw failed(loc, "the server compresses it (Content-Encoding)")
            if r.header("Content-Length").flatMap(_.trim.toLongOption).exists(_ > max) then
              if r.isSuccessful then
                throw tooLarge(loc, max, what)
            Some(max)
          ,
          onBytes,
          within
        )
      catch
        case _: RemoteTooLargeException =>
          throw tooLarge(loc, max, what)
    if r.statusCode != 200 then
      throw status(loc, r.statusCode)
    val bytes = r.contentAsBytes.getOrElse(Array.emptyByteArray)
    // A connection that ended early
    if r.header("Content-Length").flatMap(_.trim.toLongOption).exists(_ != bytes.length) then
      throw failed(loc, "the answer is incomplete")
    bytes

  end download

  private val TextFile = "a CSV or JSON file"

  /** The error of a file that is larger than is read of `what` */
  def tooLarge(loc: RemoteLocation, max: Int, what: String = TextFile): WvletLangException =
    val size =
      if max >= 1024 * 1024 then
        s"${max / 1024 / 1024} MB"
      else
        s"${max} bytes"
    failed(loc, s"it is larger than ${size}, the most that is read of ${what}")

  /** The bytes `[offset, offset + length)` in `r`, the answer to a ranged GET of `loc` */
  def rangeBody(
      loc: RemoteLocation,
      version: ObjectVersion,
      r: Response,
      offset: Long,
      length: Int
  ): Array[Byte] =
    if r.statusCode == 412 || r.statusCode == 416 then
      throw changed(loc)
    if !r.isSuccessful then
      throw status(loc, r.statusCode)
    if version.differsFrom(r) then
      throw changed(loc)
    val bytes = r.contentAsBytes.getOrElse(Array.emptyByteArray)
    if r.statusCode == 206 then
      if !contentRange(r).exists(_._1 == offset) || bytes.length != length then
        throw failed(loc, s"asked for ${length} bytes at ${offset}, but got another range")
      bytes
    else if bytes.length.toLong == version.size && offset + length <= bytes.length then
      // The server ignores ranges and sent the whole file
      java.util.Arrays.copyOfRange(bytes, offset.toInt, offset.toInt + length)
    else
      throw noRanges(loc)

  def failed(loc: RemoteLocation, why: String): WvletLangException = failedTo("read", loc, why)

  private def failedTo(verb: String, loc: RemoteLocation, why: String): WvletLangException =
    StatusCode.QUERY_EXECUTION_FAILURE.newException(s"Failed to ${verb} ${loc}: ${why}")

  def changed(loc: RemoteLocation): WvletLangException = failed(
    loc,
    "it changed while the query was reading it. Run the query again"
  )

  private def noRanges(loc: RemoteLocation): WvletLangException = failed(
    loc,
    "the server doesn't support range requests"
  )

  def notFound(loc: RemoteLocation): WvletLangException = StatusCode
    .FILE_NOT_FOUND
    .newException(s"${loc} is not found")

  private def denied(loc: RemoteLocation, code: String): WvletLangException = StatusCode
    .PERMISSION_DENIED
    .newException(s"Access to ${loc} was denied (${code})")

  private def status(loc: RemoteLocation, code: Int): WvletLangException =
    code match
      case 404 | 410 =>
        notFound(loc)
      case 401 | 403 =>
        denied(loc, s"HTTP ${code}")
      case _ =>
        failed(loc, s"HTTP ${code}")

  /**
    * The error of a query for a failed read of `loc`. Built from codes only, with no cause: what a
    * server or an SDK says may quote a signed URL, an account, or a role
    */
  def error(loc: RemoteLocation, e: Throwable): Throwable = errorTo("read", loc, e)

  /** [[error]] for a failed write */
  def writeError(loc: RemoteLocation, e: Throwable): Throwable = errorTo("write", loc, e)

  private def errorTo(verb: String, loc: RemoteLocation, e: Throwable): Throwable =
    val causes = Iterator.iterate(e)(_.getCause).takeWhile(_ != null).take(10).toSeq
    causes
      .collectFirst {
        case w: WvletLangException =>
          w
        case i: InterruptedException =>
          i
        case c: CloudException =>
          ofCloud(verb, loc, c)
        case h: HttpException if h.statusCode.isDefined =>
          status(loc, h.statusCode.get)
        case v: VirtualMachineError =>
          v
      }
      .getOrElse(failedTo(verb, loc, reason(e)))

  private def ofCloud(verb: String, loc: RemoteLocation, e: CloudException): WvletLangException =
    val code = e.code.filter(c => c.isLetterOrDigit || c == '.' || c == '_').take(60)
    (code, e.statusCode) match
      case (CloudErrorCode.NoCredentials, _) =>
        StatusCode
          .UNAUTHENTICATED
          .newException(
            s"No AWS credentials found to ${verb} ${loc}. Set them up as for the AWS CLI, or set " +
              "s3Anonymous: true in the connector for a public bucket"
          )
      case (StorageErrorCode.NoSuchKey | StorageErrorCode.NoSuchBucket, _) | (_, Some(404))
          if verb == "read" =>
        notFound(loc)
      case (_, Some(412)) =>
        changed(loc)
      case (StorageErrorCode.WrongRegion, _) =>
        failedTo(
          verb,
          loc,
          "the bucket is in another region. Set s3Region in the connector, or AWS_REGION"
        )
      case (_, Some(401 | 403)) =>
        denied(loc, code)
      case _ =>
        failedTo(verb, loc, code)

  private def reason(e: Throwable): String =
    val name = e.getClass.getSimpleName
    // Other exceptions (of a URL that can't be parsed) may quote more than an IO error does
    Option(e.getMessage)
      .filter(_ => e.isInstanceOf[java.io.IOException] || e.isInstanceOf[ParquetException])
      .flatMap(_.linesIterator.nextOption()) match
      case Some(m) =>
        s"${name}: ${UrlRedaction.redact(m).take(200)}"
      case None =>
        name

end RemoteHttp
