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

import java.io.OutputStream
import wvlet.lang.compiler.remote.RemoteLocation
import wvlet.lang.engine.exec.RemoteCall
import wvlet.lang.skill.SkillEnv
import wvlet.uni.cloud.AwsCredentialsProvider
import wvlet.uni.cloud.CloudException
import wvlet.uni.log.LogSupport
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.cloud.storage.S3Config
import wvlet.uni.cloud.storage.S3ObjectStore
import wvlet.uni.http.HttpAsyncChannel
import wvlet.uni.http.HttpChannel
import wvlet.uni.http.HttpChannelFactory
import wvlet.uni.http.HttpClientConfig
import wvlet.uni.http.HttpMethod
import wvlet.uni.http.Request
import wvlet.uni.http.Response

/**
  * Reads of S3 objects through uni's [[S3ObjectStore]], which signs the requests. uni's ranged GET
  * takes no condition, so the channel below it adds `If-Match` (S3 doesn't require that header to
  * be signed) and checks the version of each answer.
  */
private[engine] object RemoteS3 extends LogSupport:
  // One per settings, so that a credentials provider keeps what it resolved
  private val configs = scala.collection.mutable.HashMap.empty[S3Settings, S3Config]
  // The region of a bucket that isn't in the configured one
  private val regions = scala.collection.mutable.HashMap.empty[String, String]

  /** The endpoint that the AWS environment names, which uni doesn't look for */
  def environmentEndpoint: Option[String] =
    Seq("AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL").flatMap(SkillEnv.get).headOption

  /**
    * The endpoint of `s`; once another process has resolved `s`, this one's environment is ignored
    */
  private[engine] def endpointOf(
      s: S3Settings,
      environment: => Option[String] = environmentEndpoint
  ): Option[String] =
    if s.resolved then
      s.endpoint
    else
      s.endpoint.orElse(environment)

  /** uni's S3 config of `s`, with what is unset from the AWS environment and profile */
  def config(s: S3Settings): S3Config = configs.synchronized {
    configs.getOrElseUpdate(
      s, {
        val base         = S3Config.default.withPathStyle(s.pathStyle)
        val withEndpoint = endpointOf(s).fold(base)(base.withEndpoint)
        // Resolved once: it reads ~/.aws/config
        val region = s.region.getOrElse(withEndpoint.resolvedRegion)
        val c      = withEndpoint.withRegion(region)
        if s.anonymous then
          c.withCredentials(AwsCredentialsProvider.anonymous)
        else
          s.credentials.fold(c)(id => c.withCredentials(S3Credentials.provider(id)))
      }
    )
  }

  /**
    * The config for a store that uni opens for `bucket`. When no region was chosen, it starts with
    * the one the bucket was found in, and uni asks again in the region that S3 names
    */
  def storeConfig(bucket: String, s: S3Settings): S3Config =
    val c = config(s)
    if mayMove(s) then
      regionOf(bucket).fold(c)(c.withRegion).withDetectRegion(true)
    else
      c

  private def regionOf(bucket: String): Option[String] = regions.synchronized(regions.get(bucket))

  /**
    * `s` with the region and endpoint this process uses (the region that `bucket` was found in,
    * when none was chosen), so that a process with another AWS environment reaches the same service
    */
  def resolved(s: S3Settings, bucket: Option[String] = None): S3Settings =
    val c     = config(s)
    val moved = bucket.filter(_ => mayMove(s)).flatMap(regionOf)
    s.copy(region = moved.orElse(c.region), endpoint = c.endpoint, resolved = true)

  /** Forget the configs that sign with the credentials `id`, whose provider is gone */
  def forget(id: String): Unit = configs.synchronized(
    configs.filterInPlace((s, _) => !s.credentials.contains(id))
  )

  /** Use `c` for the settings `s`: for tests, which must not sign with the user's credentials */
  private[engine] def setConfig(s: S3Settings, c: S3Config): Unit = configs.synchronized(
    configs.put(s, c)
  )

  def uriOf(loc: RemoteLocation): ObjectUri = ObjectUri(loc.host, loc.path.drop(1), loc.scheme)

  // Only AWS tells the region to use instead, and only where none was chosen. The process that
  // resolved a region may not have asked the bucket yet
  private def mayMove(s: S3Settings): Boolean =
    (s.region.isEmpty || s.resolved) && s.endpoint.isEmpty && config(s).endpoint.isEmpty

  private def store(loc: RemoteLocation, s: S3Settings, channel: Channel): S3ObjectStore =
    LocationCredentials.require(loc, s)
    val base = config(s)
    val c    =
      if mayMove(s) then
        regionOf(loc.host).fold(base)(base.withRegion)
      else
        base
    S3ObjectStore(c.withHttpClient(RemoteHttp.config.withChannelFactory(channel)))

  /**
    * Sends requests for `loc`, reading `version` if given, and sends one again when its answer
    * tells that the bucket is in another region
    */
  private class Requests(loc: RemoteLocation, s: S3Settings, version: Option[ObjectVersion]):
    private def open(): (S3ObjectStore, Channel) =
      val channel = Channel(loc, version)
      (store(loc, s, channel), channel)

    @volatile
    private var current = open()

    def apply[A](request: S3ObjectStore => A): A =
      val (st, channel) = current
      try
        request(st)
      catch
        case e: Exception =>
          channel.otherRegion.filter(_ => mayMove(s)) match
            case Some(r) =>
              regions.synchronized(regions.put(loc.host, r))
              current = open()
              request(current._1)
            case None =>
              throw e

  end Requests

  private def first[A](loc: RemoteLocation, s: S3Settings)(request: S3ObjectStore => A): A =
    Requests(loc, s, None)(request)

  /** The paths of the objects directly under the folder `loc`, which ends with a slash */
  def list(loc: RemoteLocation, s: S3Settings): Seq[String] =
    try
      RemoteCall.run(first(loc, s)(_.list(uriOf(loc), false).map(_.uri.toString)))
    catch
      case e: Throwable =>
        throw RemoteHttp.error(loc, e)

  /** The current version of the object */
  def probe(loc: RemoteLocation, s: S3Settings): ObjectVersion =
    first(loc, s)(_.head(uriOf(loc))) match
      case Some(i) =>
        ObjectVersion(i.size, i.etag, i.lastModified)
      case None =>
        throw RemoteHttp.notFound(loc)

  /** A reader of `version` of the object */
  def reader(
      loc: RemoteLocation,
      s: S3Settings,
      version: ObjectVersion
  ): (Long, Int) => Array[Byte] =
    val requests = Requests(loc, s, Some(version))
    (offset, length) =>
      val bytes = requests(_.getRange(uriOf(loc), offset, length.toLong))
      if bytes.length != length then
        throw RemoteHttp.changed(loc)
      bytes

  /**
    * Write the object as `body` writes its bytes. It appears, or replaces the old one, only when
    * `body` returned and every byte is there. `body` may close the stream, which publishes nothing
    */
  def write[A](loc: RemoteLocation, s: S3Settings, contentType: String)(
      body: OutputStream => A
  ): A =
    val out =
      try
        findRegion(loc, s)
        store(loc, s, Channel(loc, None)).newOutputStream(uriOf(loc), contentType)
      catch
        case e: Throwable =>
          throw RemoteHttp.writeError(loc, e)
    val shielded =
      new OutputStream:
        override def write(b: Int): Unit                             = out.write(b)
        override def write(b: Array[Byte], off: Int, len: Int): Unit = out.write(b, off, len)
    try
      val result = body(shielded)
      out.close()
      result
    catch
      case e: Throwable =>
        out.abort()
        throw RemoteHttp.writeError(loc, e)
    finally
      RemoteFiles.forgetVersions(loc)

  // A write is sent once, so the region has to be known before. The answer tells it even to those
  // who may not read the object
  private def findRegion(loc: RemoteLocation, s: S3Settings): Unit =
    if mayMove(s) && regionOf(loc.host).isEmpty then
      try
        first(loc, s)(_.head(uriOf(loc)))
      catch
        case e: CloudException =>
          debug(s"No answer about ${loc}: ${e.code}")

  /** Sends what the store signed, conditional on `version` */
  private class Channel(loc: RemoteLocation, version: Option[ObjectVersion])
      extends HttpChannelFactory
      with HttpChannel:
    @volatile
    var otherRegion: Option[String] = None

    override def newChannel: HttpChannel           = this
    override def newAsyncChannel: HttpAsyncChannel =
      throw UnsupportedOperationException("Asynchronous reads of S3 objects")

    override def send(request: Request, config: HttpClientConfig): Response =
      val conditional =
        version
          .flatMap(_.strongETag)
          .filter(_ => request.method == HttpMethod.GET)
          .fold(request)(request.setHeader("If-Match", _))
      val r =
        if request.method == HttpMethod.POST && request.uri.contains("uploadId=") then
          RemoteHttp.sendCompletion(request)
        else
          RemoteHttp.send(conditional)
      r.header("x-amz-bucket-region")
        .filter(x => !r.isSuccessful && x.matches("[a-z0-9-]{1,40}"))
        .foreach(x => otherRegion = Some(x))
      version.foreach { v =>
        if r.isSuccessful && v.differsFrom(r) then
          throw RemoteHttp.changed(loc)
        // Checked here, as uni's store returns only the bytes
        if r.statusCode == 206 then
          val first = RemoteHttp.contentRange(r).map(x => s"bytes=${x._1}-")
          if !first.exists(f => request.header("Range").exists(_.startsWith(f))) then
            throw RemoteHttp.failed(loc, "the answer is of another range")
      }
      r

  end Channel

end RemoteS3
