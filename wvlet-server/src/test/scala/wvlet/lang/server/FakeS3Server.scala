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
package wvlet.lang.server

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import wvlet.lang.catalog.Profile
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.cloud.storage.StorageException

import java.net.InetSocketAddress
import java.net.URLDecoder
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentSkipListMap
import java.util.concurrent.Executors
import scala.jdk.CollectionConverters.*

/**
  * An S3 endpoint for tests with worker processes: serves `store` to them with path-style requests
  * (objects, ranges, conditional creates, and listings). Requests signed with the access key
  * [[FakeS3Server.DeniedKey]] are refused. With `iam`, it is STS too, and answers a request only as
  * the policies of `iam` allow
  */
class FakeS3Server(
    val store: MemoryObjectStore = MemoryObjectStore(),
    val iam: Option[FakeIam] = None
) extends AutoCloseable:
  System.setProperty("sun.net.httpserver.nodelay", "true")
  private val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 256)
  private val pool   = Executors.newCachedThreadPool { (r: Runnable) =>
    val t = Thread(r, "fake-s3")
    t.setDaemon(true)
    t
  }

  // The parts of each upload in progress, by its id
  private val uploads = ConcurrentHashMap[String, ConcurrentSkipListMap[Int, Array[Byte]]]()

  /** Answer every part of an upload from this number on with an error */
  @volatile
  var failsFromPart: Int = Int.MaxValue

  /** Publish the next upload in parts, but answer with an error */
  @volatile
  var losesNextCompletion: Boolean = false

  /** How many uploads were started, and neither completed nor aborted */
  def openUploads: Int = uploads.size

  server.setExecutor(pool)
  server.createContext(
    "/",
    x =>
      try
        answer(x)
      catch
        case _: java.io.IOException =>
        // The client gave up
      finally
        x.close()
  )

  server.start()

  val url: String = s"http://127.0.0.1:${server.getAddress.getPort}"

  private def decode(s: String): String = URLDecoder.decode(s.replace("+", "%2B"), "UTF-8")

  private def answer(x: HttpExchange): Unit =
    def header(name: String): Option[String] = Option(x.getRequestHeaders.getFirst(name))
    def send(status: Int, body: Array[Byte] = Array.emptyByteArray): Unit =
      if body.isEmpty || x.getRequestMethod == "HEAD" then
        x.sendResponseHeaders(status, -1)
      else
        x.sendResponseHeaders(status, body.length)
        x.getResponseBody.write(body)
    def error(status: Int, code: String): Unit = send(
      status,
      s"<Error><Code>${code}</Code><Message>${code}</Message></Error>".getBytes("UTF-8")
    )
    val body          = x.getRequestBody.readAllBytes()
    val path          = decode(x.getRequestURI.getRawPath.stripPrefix("/"))
    val (bucket, key) = path.span(_ != '/')
    val uri           = ObjectUri(bucket, key.stripPrefix("/"))
    val query         =
      Option(x.getRequestURI.getRawQuery)
        .getOrElse("")
        .split('&')
        .collect { case s"${k}=${v}" =>
          k -> decode(v)
        }
        .toMap
    val uploadId = query.get("uploadId")
    // What the object is, as S3 says it in the answer of each read
    def describe(): Unit = store
      .head(uri)
      .foreach { i =>
        i.etag.foreach(x.getResponseHeaders.set("ETag", _))
        i.lastModified.foreach(x.getResponseHeaders.set("Last-Modified", _))
      }
    val signedWith = header("Authorization")
      .collect { case s"${_}Credential=${key}/${_}" =>
        key
      }
      .getOrElse("")

    // Real S3 tells that an object is missing only to those who may list the bucket. The condition
    // on the prefix of a listing holds for no read of an object
    def refusal(i: FakeIam): Option[Int] =
      val lists = query.contains("list-type")
      def may(action: String, resource: String, conditions: Map[String, String] = Map.empty) = i
        .allows(signedWith, header("X-Amz-Security-Token"), action, resource, conditions)
      val bucketArn = s"arn:aws:s3:::${bucket}"
      if lists then
        Option.unless(
          may("s3:ListBucket", bucketArn, query.get("prefix").map("s3:prefix" -> _).toMap)
        )(403)
      else
        val action =
          x.getRequestMethod match
            case "PUT" | "POST" =>
              "s3:PutObject"
            case "DELETE" if uploadId.isDefined =>
              "s3:AbortMultipartUpload"
            case "DELETE" =>
              "s3:DeleteObject"
            case _ =>
              "s3:GetObject"
        if !may(action, s"${bucketArn}/${uri.key}") then
          Some(403)
        else
          Option.when(
            action == "s3:GetObject" && store.head(uri).isEmpty && !may("s3:ListBucket", bucketArn)
          )(403)

    def assumeRole(i: FakeIam): Unit =
      val form =
        String(body, "UTF-8")
          .split('&')
          .collect { case s"${k}=${v}" =>
            URLDecoder.decode(k, "UTF-8") -> URLDecoder.decode(v, "UTF-8")
          }
          .toMap
      i.assume(form, signedWith) match
        case Some(s) =>
          send(
            200,
            s"""<AssumeRoleResponse><AssumeRoleResult><Credentials>
               |<AccessKeyId>${s.key}</AccessKeyId><SecretAccessKey>${s.secret}</SecretAccessKey>
               |<SessionToken>${s.token}</SessionToken><Expiration>${s.expiration}</Expiration>
               |</Credentials></AssumeRoleResult></AssumeRoleResponse>"""
              .stripMargin
              .getBytes("UTF-8")
          )
        case None =>
          error(403, "AccessDenied")

    if header("Authorization").exists(_.contains(FakeS3Server.DeniedKey)) then
      error(403, "AccessDenied")
    else if iam.isDefined && x.getRequestMethod == "POST" && path.isEmpty then
      assumeRole(iam.get)
    else if iam.exists(refusal(_).isDefined) then
      error(403, "AccessDenied")
    else
      try
        x.getRequestMethod match
          case "POST" if query.contains("uploads") =>
            val id = s"upload-${System.nanoTime()}"
            uploads.put(id, ConcurrentSkipListMap())
            send(
              200,
              s"<InitiateMultipartUploadResult><UploadId>${id}</UploadId></InitiateMultipartUploadResult>"
                .getBytes("UTF-8")
            )
          case "PUT" if uploadId.isDefined =>
            val n = query("partNumber").toInt
            if n >= failsFromPart then
              error(400, "RequestTimeout")
            else
              uploads.get(uploadId.get).put(n, body)
              x.getResponseHeaders.set("ETag", s"\"part-${n}\"")
              send(200)
          case "POST" if uploadId.isDefined =>
            Option(uploads.remove(uploadId.get)) match
              case None =>
                error(404, "NoSuchUpload")
              case Some(parts) =>
                store.put(uri, parts.values.asScala.toArray.flatten)
                if losesNextCompletion then
                  losesNextCompletion = false
                  error(503, "SlowDown")
                else
                  send(200, "<CompleteMultipartUploadResult/>".getBytes("UTF-8"))
          case "DELETE" if uploadId.isDefined =>
            uploads.remove(uploadId.get)
            send(204)
          case "PUT" if header("If-None-Match").isDefined =>
            store.putIfAbsent(uri, body) match
              case Some(v) =>
                x.getResponseHeaders.set("ETag", s"\"${v}\"")
                send(200)
              case None =>
                error(412, "PreconditionFailed")
          case "PUT" =>
            store.put(uri, body)
            send(200)
          case "DELETE" =>
            store.delete(uri)
            send(204)
          case "HEAD" =>
            store.head(uri) match
              case Some(i) =>
                describe()
                x.getResponseHeaders.set("Content-Length", i.size.toString)
                send(200)
              case None =>
                send(404)
          case _ if query.contains("list-type") =>
            send(200, listing(bucket, query).getBytes("UTF-8"))
          case _ =>
            describe()
            header("Range") match
              case Some(s"bytes=${from}-${to}") =>
                val all  = store.get(uri)
                val part = all.slice(from.toInt, to.toLong.min(all.length - 1L).toInt + 1)
                x.getResponseHeaders
                  .set(
                    "Content-Range",
                    s"bytes ${from}-${from.toInt + part.length - 1}/${all.length}"
                  )
                send(206, part)
              case _ =>
                send(200, store.get(uri))
      catch
        case e: StorageException if e.isNotFound =>
          error(404, "NoSuchKey")
    end if

  end answer

  private def listing(bucket: String, query: Map[String, String]): String =
    val found = store.list(
      ObjectUri(bucket, query.getOrElse("prefix", "")),
      recursive = !query.contains("delimiter")
    )
    val entries = found.map { o =>
      if o.isDirectory then
        s"<CommonPrefixes><Prefix>${o.uri.key}</Prefix></CommonPrefixes>"
      else
        s"<Contents><Key>${o.uri.key}</Key><Size>${o.size}</Size><LastModified>${o
            .lastModified
            .get}</LastModified><ETag>${o.etag.getOrElse("")}</ETag></Contents>"
    }
    s"<ListBucketResult>${entries.mkString}<IsTruncated>false</IsTruncated></ListBucketResult>"

  override def close(): Unit =
    server.stop(0)
    pool.shutdownNow()

end FakeS3Server

object FakeS3Server:
  val DeniedKey: String = "DENIEDKEY"

  /** AWS environment variables of a process with access, or with keys that are refused */
  def environment(allowed: Boolean = true): Map[String, String] = Map(
    "AWS_ACCESS_KEY_ID" -> (
      if allowed then
        "TESTKEY"
      else
        DeniedKey
    ),
    "AWS_SECRET_ACCESS_KEY" -> "test-secret",
    "AWS_REGION"            -> "us-east-1"
  )

  /** The settings of a connector that reads the server at `url` */
  def properties(url: String): Map[String, Any] = Map(
    "s3Endpoint"  -> url,
    "s3Region"    -> "us-east-1",
    "s3PathStyle" -> true,
    "s3Anonymous" -> true
  )

  /** The default profile, with its connectors reading the server at `url` */
  def profile(url: String): Profile =
    val p = Profile.defaultWvletProfile
    p.copy(connectors = p.connectors.map(c => c.copy(properties = c.properties ++ properties(url))))
