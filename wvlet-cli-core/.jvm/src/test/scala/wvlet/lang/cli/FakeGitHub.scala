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

import wvlet.lang.engine.expr.Encoding
import wvlet.uni.http.*
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.time.Instant
import java.time.OffsetDateTime
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.mutable
import scala.jdk.CollectionConverters.*

/**
  * The subset of GitHub's Git Database API and of the Git LFS batch API that [[GitHubRemoteTest]]
  * uses, served from bare repository `bare` through the `git` command, so git writes and checks
  * every object. `org/repo` is the repository; the API is under `/api`, LFS under
  * `/org/repo.git/info/lfs`. Requests need `Authorization: Bearer <token>` (Basic for LFS)
  */
class FakeGitHub(bare: File, token: String):
  /** Answers the next n writes with 429 and `retry-after: 1` */
  val throttle = AtomicInteger(0)

  /** Answers the next n writes with 403 and a secondary rate limit message */
  val secondaryLimit = AtomicInteger(0)

  /** Times of the writes that were served, and the count of refused ones */
  val writes: mutable.ArrayBuffer[Long] = mutable.ArrayBuffer.empty
  val limited                           = AtomicInteger(0)

  /** Run before a ref update: a push that races the sync's */
  @volatile
  var beforeRefUpdate: () => Unit = () => ()

  /** Answer recursive tree reads as truncated, so the client walks the tree */
  @volatile
  var truncateTrees = false

  /** The LFS server is down */
  @volatile
  var lfsDown = false

  /** The LFS batch API takes requests without credentials */
  @volatile
  var lfsAnonymous = false

  /** The branches take changes only through pull requests, and how often one was to be moved */
  @volatile
  var protectedBranch = false

  val refUpdates = AtomicInteger(0)

  /** LFS objects by oid, and how many uploads each got */
  val lfs     = ConcurrentHashMap[String, Array[Byte]]()
  val uploads = AtomicInteger(0)

  /** Every Authorization header received, to check what the client sent */
  val authorizations = ConcurrentHashMap.newKeySet[String]()

  private var port = 0

  def apiUrl: String  = s"http://127.0.0.1:${port}/api"
  def repoUrl: String = s"http://127.0.0.1:${port}/org/repo"

  /** Serves while `f` runs */
  def serve[A](f: => A): A = Http
    .server
    .withHost("127.0.0.1")
    .withPort(0)
    .withMaxContentLength(64 * 1024 * 1024)
    .withHandler((r: Request) => handle(r))
    .start { s =>
      port = s.localPort
      f
    }

  // ---- git ----

  private def git(
      args: Seq[String],
      stdin: Array[Byte] = Array.emptyByteArray,
      env: Map[String, String] = Map.empty
  ): (Int, Array[Byte], String) =
    val in  = File.createTempFile("fake-github-in", ".bin")
    val out = File.createTempFile("fake-github-out", ".bin")
    val err = File.createTempFile("fake-github-err", ".txt")
    try
      Files.write(in.toPath, stdin)
      val pb = ProcessBuilder((Seq("git", "-C", bare.getPath) ++ args).asJava)
      env.foreach((k, v) => pb.environment().put(k, v))
      pb.redirectInput(in).redirectOutput(out).redirectError(err)
      val code = pb.start().waitFor()
      (
        code,
        Files.readAllBytes(out.toPath),
        String(Files.readAllBytes(err.toPath), StandardCharsets.UTF_8)
      )
    finally
      in.delete()
      out.delete()
      err.delete()

  private def gitText(args: String*): String =
    val (code, out, err) = git(args)
    if code != 0 then
      throw IllegalStateException(s"git ${args.mkString(" ")}: ${err}")
    String(out, StandardCharsets.UTF_8).trim

  private def gitOk(args: String*): Option[String] =
    val (code, out, _) = git(args)
    Option.when(code == 0)(String(out, StandardCharsets.UTF_8).trim)

  private def isEmpty: Boolean = gitText("for-each-ref").isEmpty

  // ---- answers ----

  private def json(status: Int, v: JSONValue): Response = Response(HttpStatus.ofCode(status))
    .withJsonContent(v.toJSON)

  private def message(status: Int, m: String): Response = json(
    status,
    JSONObject(Seq("message" -> JSONString(m)))
  )

  private def body(r: Request): JSONObject = JSON
    .parse(r.content.toContentString)
    .asInstanceOf[JSONObject]

  private def s(o: JSONObject, k: String): String =
    o.get(k) match
      case Some(JSONString(v)) =>
        v
      case other =>
        throw IllegalArgumentException(s"${k}: ${other}")

  private def handle(r: Request): Response =
    r.header("Authorization").foreach(authorizations.add)
    val path = r.path
    try
      if path.startsWith("/api/repos/org/repo/git/") then
        if r.header("Authorization") != Some(s"Bearer ${token}") then
          message(401, "Bad credentials")
        else
          api(r, path.stripPrefix("/api/repos/org/repo/git/"))
      else if path.startsWith("/org/repo.git/info/lfs/") then
        if lfsDown then
          message(503, "LFS is down")
        else if !lfsAnonymous && r.header("Authorization") != Some(GitHubAuth.basic(token)) then
          message(401, "Bad credentials")
        else
          lfsBatch(r)
      else if path.startsWith("/lfs-objects/") then
        lfsObject(r, path.stripPrefix("/lfs-objects/"))
      else
        message(404, "Not Found")
    catch
      case e: Exception =>
        message(500, e.getMessage)

  private def api(r: Request, rest: String): Response =
    if r.method != HttpMethod.GET then
      if throttle.getAndUpdate(n => (n - 1).max(0)) > 0 then
        limited.incrementAndGet()
        return message(429, "You have exceeded a secondary rate limit").setHeader(
          "Retry-After",
          "1"
        )
      if secondaryLimit.getAndUpdate(n => (n - 1).max(0)) > 0 then
        limited.incrementAndGet()
        return message(403, "You have exceeded a secondary rate limit. Please wait a few minutes")
          .setHeader("Retry-After", "1")
      synchronized(writes += System.currentTimeMillis())
    val parts = rest.split('/').toList.map(java.net.URLDecoder.decode(_, StandardCharsets.UTF_8))
    (r.method, parts) match
      case (HttpMethod.GET, "ref" :: "heads" :: branch) =>
        if isEmpty then
          message(409, "Git Repository is empty.")
        else
          gitOk("rev-parse", "--verify", "-q", s"refs/heads/${branch.mkString("/")}") match
            case Some(sha) =>
              json(
                200,
                JSONObject(
                  Seq(
                    "ref"    -> JSONString(s"refs/heads/${branch.mkString("/")}"),
                    "object" ->
                      JSONObject(Seq("sha" -> JSONString(sha), "type" -> JSONString("commit")))
                  )
                )
              )
            case None =>
              message(404, "Not Found")
      case (HttpMethod.GET, "commits" :: sha :: Nil) =>
        readCommit(sha)
      case (HttpMethod.GET, "trees" :: sha :: Nil) =>
        readTree(sha, r.getQueryParam("recursive").isDefined)
      case (HttpMethod.GET, "blobs" :: sha :: Nil) =>
        val bytes = gitBytes("cat-file", "blob", sha)
        json(
          200,
          JSONObject(
            Seq(
              "sha"      -> JSONString(sha),
              "encoding" -> JSONString("base64"),
              "content"  -> JSONString(java.util.Base64.getMimeEncoder.encodeToString(bytes))
            )
          )
        )
      case (HttpMethod.POST, "blobs" :: Nil) =>
        if isEmpty then
          message(409, "Git Repository is empty.")
        else
          val b     = body(r)
          val bytes = java.util.Base64.getDecoder.decode(s(b, "content"))
          json(201, JSONObject(Seq("sha" -> JSONString(hashObject("blob", bytes)))))
      case (HttpMethod.POST, "trees" :: Nil) =>
        writeTree(body(r))
      case (HttpMethod.POST, "commits" :: Nil) =>
        writeCommit(body(r))
      case (HttpMethod.POST, "refs" :: Nil) =>
        val b = body(r)
        beforeRefUpdate()
        val (code, _, _) = git(Seq("update-ref", s(b, "ref"), s(b, "sha"), ""))
        if code == 0 then
          json(201, b)
        else
          message(422, "Reference already exists")
      case (HttpMethod.PATCH, "refs" :: "heads" :: branch) =>
        val b   = body(r)
        val ref = s"refs/heads/${branch.mkString("/")}"
        val sha = s(b, "sha")
        refUpdates.incrementAndGet()
        if protectedBranch then
          return message(422, "Changes must be made through a pull request")
        beforeRefUpdate()
        val cur = gitText("rev-parse", ref)
        val ff  = git(Seq("merge-base", "--is-ancestor", cur, sha))._1 == 0
        if !ff && !b.get("force").contains(JSONBoolean(true)) then
          message(422, "Update is not a fast forward")
        else if git(Seq("update-ref", ref, sha, cur))._1 != 0 then
          message(422, "Reference cannot be updated")
        else
          json(
            200,
            JSONObject(
              Seq("ref" -> JSONString(ref), "object" -> JSONObject(Seq("sha" -> JSONString(sha))))
            )
          )
      case _ =>
        message(404, "Not Found")
    end match

  end api

  private def gitBytes(args: String*): Array[Byte] =
    val (code, out, err) = git(args)
    if code != 0 then
      throw IllegalStateException(s"git ${args.mkString(" ")}: ${err}")
    out

  private def hashObject(kind: String, bytes: Array[Byte]): String =
    val (code, out, err) = git(Seq("hash-object", "-t", kind, "-w", "--stdin"), bytes)
    if code != 0 then
      throw IllegalStateException(s"git hash-object: ${err}")
    String(out, StandardCharsets.UTF_8).trim

  // GitHub answers dates in UTC
  private def ident(line: String): JSONObject =
    val Pattern = """(.*) <(.*)> (\d+) ([+-]\d{4})""".r
    line match
      case Pattern(name, email, epoch, _) =>
        JSONObject(
          Seq(
            "name"  -> JSONString(name),
            "email" -> JSONString(email),
            "date"  -> JSONString(Instant.ofEpochSecond(epoch.toLong).toString)
          )
        )

  private def readCommit(sha: String): Response =
    val raw              = String(gitBytes("cat-file", "commit", sha), StandardCharsets.UTF_8)
    val split            = raw.indexOf("\n\n")
    val header           = raw.substring(0, split).linesIterator.toSeq
    def field(k: String) = header.filter(_.startsWith(s"${k} ")).map(_.substring(k.length + 1))
    json(
      200,
      JSONObject(
        Seq(
          "sha"     -> JSONString(sha),
          "tree"    -> JSONObject(Seq("sha" -> JSONString(field("tree").head))),
          "parents" ->
            JSONArray(
              field("parent").map(p => JSONObject(Seq("sha" -> JSONString(p)))).toIndexedSeq
            ),
          "author"    -> ident(field("author").head),
          "committer" -> ident(field("committer").head),
          "message"   -> JSONString(raw.substring(split + 2))
        )
      )
    )

  private def readTree(sha: String, recursive: Boolean): Response =
    val args =
      Seq("ls-tree", "-z") ++ (
        if recursive then
          Seq("-r", "-t")
        else
          Nil
      ) :+ sha
    val entries = String(gitBytes(args*), StandardCharsets.UTF_8)
      .split('\u0000')
      .filter(_.nonEmpty)
      .toSeq
      .map { e =>
        val tab                = e.indexOf('\t')
        val Array(mode, t, id) = e.substring(0, tab).split(' ')
        JSONObject(
          Seq(
            "path" -> JSONString(e.substring(tab + 1)),
            "mode" -> JSONString(mode),
            "type" -> JSONString(t),
            "sha"  -> JSONString(id)
          )
        )
      }
    val truncated = recursive && truncateTrees
    json(
      200,
      JSONObject(
        Seq(
          "sha"  -> JSONString(sha),
          "tree" ->
            JSONArray(
              (
                if truncated then
                  entries.take(1)
                else
                  entries
              ).toIndexedSeq
            ),
          "truncated" -> JSONBoolean(truncated)
        )
      )
    )

  end readTree

  private def writeTree(b: JSONObject): Response =
    val index = File.createTempFile("fake-github-index", "")
    index.delete()
    val env = Map("GIT_INDEX_FILE" -> index.getPath)
    try
      b.get("base_tree") match
        case Some(JSONString(base)) =>
          git(Seq("read-tree", base), env = env)
        case _ =>
          git(Seq("read-tree", "--empty"), env = env)
      val info =
        b.get("tree")
          .get
          .asInstanceOf[JSONArray]
          .v
          .collect { case e: JSONObject =>
            e.get("sha") match
              case Some(JSONString(sha)) =>
                s"${s(e, "mode")} ${sha}\t${s(e, "path")}\u0000"
              case _ =>
                s"0 ${"0" * 40}\t${s(e, "path")}\u0000"
          }
          .mkString
      val (c1, _, e1) = git(
        Seq("update-index", "-z", "--index-info"),
        info.getBytes(StandardCharsets.UTF_8),
        env
      )
      if c1 != 0 then
        return message(422, e1)
      val (c2, out, e2) = git(Seq("write-tree"), env = env)
      if c2 != 0 then
        message(422, e2)
      else
        json(201, JSONObject(Seq("sha" -> JSONString(String(out, StandardCharsets.UTF_8).trim))))
    finally
      index.delete()
    end try

  end writeTree

  private def writeCommit(b: JSONObject): Response =
    def line(k: String): String =
      val p = b.get(k).get.asInstanceOf[JSONObject]
      val t = OffsetDateTime.parse(s(p, "date"))
      val o = t.getOffset.getTotalSeconds / 60
      f"${s(p, "name")} <${s(p, "email")}> ${t.toEpochSecond} ${
          if o < 0 then
            "-"
          else
            "+"
        }${o.abs / 60}%02d${o.abs % 60}%02d"
    val parents = b
      .get("parents")
      .collect { case JSONArray(v) =>
        v.collect { case JSONString(p) =>
          p
        }
      }
      .getOrElse(Nil)
    val raw = StringBuilder()
    raw.append(s"tree ${s(b, "tree")}\n")
    parents.foreach(p => raw.append(s"parent ${p}\n"))
    raw.append(s"author ${line("author")}\n")
    raw.append(s"committer ${line("committer")}\n\n")
    raw.append(s(b, "message"))
    json(
      201,
      JSONObject(
        Seq(
          "sha" -> JSONString(hashObject("commit", raw.toString.getBytes(StandardCharsets.UTF_8)))
        )
      )
    )

  end writeCommit

  // ---- LFS ----

  private def lfsBatch(r: Request): Response =
    val b       = body(r)
    val op      = s(b, "operation")
    val objects = b
      .get("objects")
      .get
      .asInstanceOf[JSONArray]
      .v
      .collect { case o: JSONObject =>
        o
      }
    val answers = objects.map { o =>
      val oid    = s(o, "oid")
      val size   = o.get("size").get
      val href   = s"http://127.0.0.1:${port}/lfs-objects/${oid}"
      val action =
        (op, lfs.containsKey(oid)) match
          case ("upload", true) =>
            None
          case ("upload", false) =>
            Some(
              "actions" ->
                JSONObject(
                  Seq(
                    "upload" ->
                      JSONObject(
                        Seq(
                          "href"   -> JSONString(href),
                          "header" -> JSONObject(Seq("X-Lfs-Ticket" -> JSONString("ok")))
                        )
                      )
                  )
                )
            )
          case (_, true) =>
            Some(
              "actions" ->
                JSONObject(
                  Seq(
                    "download" ->
                      JSONObject(
                        Seq(
                          "href"   -> JSONString(href),
                          "header" -> JSONObject(Seq("X-Lfs-Ticket" -> JSONString("ok")))
                        )
                      )
                  )
                )
            )
          case (_, false) =>
            Some(
              "error" ->
                JSONObject(
                  Seq("code" -> JSONLong(404), "message" -> JSONString("Object does not exist"))
                )
            )
      JSONObject(Seq("oid" -> JSONString(oid), "size" -> size) ++ action.toSeq)
    }
    Response(HttpStatus.ofCode(200))
      .withBytesContent(
        JSONObject(
          Seq("transfer" -> JSONString("basic"), "objects" -> JSONArray(answers.toIndexedSeq))
        ).toJSON.getBytes(StandardCharsets.UTF_8)
      )
      .setHeader("Content-Type", "application/vnd.git-lfs+json")

  end lfsBatch

  private def lfsObject(r: Request, oid: String): Response =
    if r.header("X-Lfs-Ticket") != Some("ok") || r.header("Authorization").isDefined then
      message(403, "Bad ticket")
    else if r.method == HttpMethod.PUT then
      val bytes = r.content.toContentBytes
      if Encoding.sha256(bytes) != oid then
        message(422, "Content doesn't match its oid")
      else
        lfs.put(oid, bytes)
        uploads.incrementAndGet()
        Response(HttpStatus.ofCode(200))
    else
      Option(lfs.get(oid)) match
        case Some(bytes) =>
          Response(HttpStatus.ofCode(200)).withBytesContent(bytes)
        case None =>
          message(404, "Not Found")

end FakeGitHub

object GitHubAuth:
  def basic(token: String): String = wvlet
    .lang
    .engine
    .catalog
    .lstore
    .git
    .GitHubHttp
    .basic("x-access-token", token)
