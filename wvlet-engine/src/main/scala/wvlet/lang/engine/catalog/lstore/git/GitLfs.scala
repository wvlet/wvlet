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
import wvlet.lang.engine.expr.Encoding
import wvlet.uni.http.HttpMethod
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONLong
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue

import java.nio.charset.StandardCharsets
import scala.util.chaining.*

/** A Git LFS server: where large files tracked by `.gitattributes` keep their content */
trait GitLfs:
  /**
    * Stores the content of each pointer the server doesn't hold yet. `content` is read only for
    * those, so a file the server has needs no read
    */
  def upload(objects: Seq[(GitLfsPointer, () => Array[Byte])]): Unit

  /** The content of each pointer, by oid, checked against its SHA-256 and size */
  def download(pointers: Seq[GitLfsPointer]): Map[String, Array[Byte]]

object GitLfs:
  /**
    * The LFS endpoint git uses by default for remote `url`: `<url>.git/info/lfs` over HTTPS (HTTP
    * for an `http://` remote). None for a local path, which has no LFS server
    */
  def endpointOf(url: String): Option[String] =
    val https =
      if url.startsWith("https://") || url.startsWith("http://") then
        Some(url)
      else if url.startsWith("ssh://") then
        Some(s"https://${url.stripPrefix("ssh://").split('@').last.replaceFirst(":[0-9]+/", "/")}")
      else if isScpLike(url) then
        // scp-like `git@host:owner/repo.git`
        Some(s"https://${url.split('@').last.replaceFirst(":", "/")}")
      else
        None
    https.map(u => s"${GitRemote.redact(u).stripSuffix("/").stripSuffix(".git")}.git/info/lfs")

  // `host:path` with the colon before any slash; a one-letter host is a Windows drive
  private def isScpLike(url: String): Boolean =
    val colon = url.indexOf(':')
    val slash = url.indexOf('/')
    !url.contains("://") && colon > 1 && (slash < 0 || colon < slash) && !url.contains('\\')

/**
  * A client of the Git LFS batch API (`<endpoint>/objects/batch`) with the basic transfer: the
  * server answers, per object, where to upload or download it, and leaves out uploads of objects it
  * holds
  */
class GitLfsClient(endpoint: String, http: GitHubHttp) extends GitLfs:
  private val MediaType = "application/vnd.git-lfs+json"

  private def batch(operation: String, pointers: Seq[GitLfsPointer]): Seq[JSONObject] =
    val body = JSONObject(
      Seq(
        "operation" -> JSONString(operation),
        "transfers" -> JSONArray(IndexedSeq(JSONString("basic"))),
        "objects"   ->
          JSONArray(
            pointers
              .map(p => JSONObject(Seq("oid" -> JSONString(p.oid), "size" -> JSONLong(p.size))))
              .toIndexedSeq
          ),
        "hash_algo" -> JSONString("sha256")
      )
    )
    val u = s"${endpoint.stripSuffix("/")}/objects/batch"
    val r = http.send(
      HttpMethod.POST,
      u,
      Some(body.toJSON.getBytes(StandardCharsets.UTF_8)),
      Seq("Accept" -> MediaType),
      MediaType
    )
    if !r.isSuccessful then
      throw GitHubHttp.failure(HttpMethod.POST, u, r)
    GitHubHttp.parseObject(r).get("objects") match
      case Some(JSONArray(v)) =>
        v.collect { case o: JSONObject =>
          o
        }
      case _ =>
        Nil

  end batch

  private def action(o: JSONObject, name: String): Option[(String, Seq[(String, String)])] = o
    .get("actions")
    .collect { case a: JSONObject =>
      a.get(name)
    }
    .flatten
    .collect { case a: JSONObject =>
      val href =
        a.get("href") match
          case Some(JSONString(h)) =>
            h
          case _ =>
            throw StatusCode.UNEXPECTED_STATE.newException(s"LFS ${name} action without href")
      val headers =
        a.get("header") match
          case Some(h: JSONObject) =>
            h.v
              .collect { case (k, JSONString(v)) =>
                k -> v
              }
          case _ =>
            Nil
      (href, headers)
    }

  private def checkError(o: JSONObject, oid: String): Unit = o
    .get("error")
    .collect { case e: JSONObject =>
      e
    }
    .foreach { e =>
      val msg = e
        .get("message")
        .collect { case JSONString(m) =>
          m
        }
        .getOrElse("")
      throw StatusCode
        .UNEXPECTED_STATE
        .newException(s"LFS server ${endpoint} refused object ${oid}: ${msg}")
    }

  // An action's own headers authorize it; else the endpoint's credentials go to its host only
  private def ownsCredentials(href: String, headers: Seq[(String, String)]): Boolean =
    headers.isEmpty && GitHubHttp.originOf(href) == GitHubHttp.originOf(endpoint)

  private def oidOf(o: JSONObject): String =
    o.get("oid") match
      case Some(JSONString(s)) =>
        s
      case _ =>
        ""

  override def upload(objects: Seq[(GitLfsPointer, () => Array[Byte])]): Unit =
    if objects.nonEmpty then
      val byOid = objects.map((p, c) => p.oid -> (p, c)).toMap
      batch("upload", objects.map(_._1).distinct).foreach { o =>
        val oid = oidOf(o)
        checkError(o, oid)
        val (p, content) = byOid.getOrElse(
          oid,
          throw StatusCode.UNEXPECTED_STATE.newException(s"LFS server answered for object ${oid}")
        )
        action(o, "upload").foreach { (href, headers) =>
          val bytes = content()
          if bytes.length.toLong != p.size || Encoding.sha256(bytes) != p.oid then
            throw StatusCode.UNEXPECTED_STATE.newException(s"Content of ${oid} changed")
          val r = http.send(
            HttpMethod.PUT,
            href,
            Some(bytes),
            headers,
            "application/octet-stream",
            authorize = ownsCredentials(href, headers)
          )
          if !r.isSuccessful then
            throw GitHubHttp.failure(HttpMethod.PUT, href, r)
          action(o, "verify").foreach { (vh, vheaders) =>
            val body = JSONObject(Seq("oid" -> JSONString(oid), "size" -> JSONLong(p.size)))
            val v    = http.send(
              HttpMethod.POST,
              vh,
              Some(body.toJSON.getBytes(StandardCharsets.UTF_8)),
              vheaders :+ ("Accept" -> MediaType),
              MediaType,
              authorize = ownsCredentials(vh, vheaders)
            )
            if !v.isSuccessful then
              throw GitHubHttp.failure(HttpMethod.POST, vh, v)
          }
        }
      }

  override def download(pointers: Seq[GitLfsPointer]): Map[String, Array[Byte]] =
    if pointers.isEmpty then
      Map.empty
    else
      val wanted = pointers.map(p => p.oid -> p).toMap
      batch("download", wanted.values.toSeq)
        .map { o =>
          val oid = oidOf(o)
          checkError(o, oid)
          val p = wanted.getOrElse(
            oid,
            throw StatusCode.UNEXPECTED_STATE.newException(s"LFS server answered for object ${oid}")
          )
          val (href, headers) = action(o, "download").getOrElse(
            throw StatusCode.UNEXPECTED_STATE.newException(s"LFS server can't serve object ${oid}")
          )
          val r = http.send(
            HttpMethod.GET,
            href,
            None,
            headers,
            authorize = ownsCredentials(href, headers)
          )
          if !r.isSuccessful then
            throw GitHubHttp.failure(HttpMethod.GET, href, r)
          val bytes = r.contentAsBytes.getOrElse(Array.emptyByteArray)
          if bytes.length.toLong != p.size || Encoding.sha256(bytes) != p.oid then
            throw StatusCode
              .UNEXPECTED_STATE
              .newException(s"LFS object ${oid} from ${endpoint} doesn't match its pointer")
          oid -> bytes
        }
        .toMap
        .tap { got =>
          wanted
            .keys
            .find(k => !got.contains(k))
            .foreach { oid =>
              throw StatusCode.UNEXPECTED_STATE.newException(s"LFS server left out object ${oid}")
            }
        }

end GitLfsClient

/**
  * Which files `.gitattributes` files give `filter=lfs`: those git-lfs stores as pointers. Patterns
  * follow gitattributes(5): one without a `/` matches a file name at any depth under its
  * `.gitattributes`, one with a `/` matches the path from there; later lines, and files deeper in
  * the tree, override earlier ones
  */
object GitAttributes:
  /**
    * Whether `path` is tracked by LFS, reading each `.gitattributes` on its way from the root with
    * `read` (`.gitattributes`, `docs/.gitattributes`, ...)
    */
  def isLfs(path: String, read: String => Option[String]): Boolean =
    val parts = path.split('/').toSeq
    var lfs   = false
    // The root, then each folder down to the file's own
    (0 until parts.size)
      .map(parts.take)
      .foreach { dir =>
        val prefix =
          if dir.isEmpty then
            ""
          else
            s"${dir.mkString("/")}/"
        read(s"${prefix}.gitattributes").foreach { text =>
          val rel = path.substring(prefix.length)
          text
            .linesIterator
            .map(_.trim)
            .filter(l => l.nonEmpty && !l.startsWith("#"))
            .foreach { line =>
              val tokens = line.split("\\s+").toSeq
              if tokens.size > 1 && matches(tokens.head, rel) then
                tokens
                  .tail
                  .foreach {
                    case "filter=lfs" =>
                      lfs = true
                    case a if a.startsWith("filter=") || a == "-filter" || a == "!filter" =>
                      lfs = false
                    case _ =>
                  }
            }
        }
      }
    lfs

  end isLfs

  /** Whether gitattributes pattern `pattern` matches file `rel`, relative to its file's folder */
  def matches(pattern: String, rel: String): Boolean =
    if pattern.endsWith("/") then
      // A folder pattern applies to no file
      false
    else
      val anchored = pattern.contains('/')
      val p        = pattern.stripPrefix("/")
      val target   =
        if anchored then
          rel
        else
          rel.substring(rel.lastIndexOf('/') + 1)
      globToRegex(p).matches(target)

  private def globToRegex(glob: String): scala.util.matching.Regex =
    val b = StringBuilder()
    var i = 0
    while i < glob.length do
      glob(i) match
        case '*' if glob.startsWith("**/", i) =>
          b.append("(?:.*/)?")
          i += 3
        case '*' if glob.startsWith("**", i) =>
          b.append(".*")
          i += 2
        case '*' =>
          b.append("[^/]*")
          i += 1
        case '?' =>
          b.append("[^/]")
          i += 1
        case '[' if glob.indexOf(']', i + 1) > i + 1 =>
          val end  = glob.indexOf(']', i + 1)
          val body = glob.substring(i + 1, end)
          val neg  = body.startsWith("!") || body.startsWith("^")
          val set  =
            (
              if neg then
                body.drop(1)
              else
                body
            ).replace("\\", "\\\\")
          b.append(
            if neg then
              s"[^/${set}]"
            else
              s"[${set}]"
          )
          i = end + 1
        case '\\' if i + 1 < glob.length =>
          b.append(java.util.regex.Pattern.quote(glob(i + 1).toString))
          i += 2
        case c =>
          b.append(java.util.regex.Pattern.quote(c.toString))
          i += 1
    end while
    b.toString.r

  end globToRegex

end GitAttributes
