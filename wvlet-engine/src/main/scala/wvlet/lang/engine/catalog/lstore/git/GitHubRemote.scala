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
import wvlet.uni.http.HttpMethod
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONBoolean
import wvlet.uni.json.JSON.JSONNull
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.log.LogSupport

import java.nio.charset.StandardCharsets
import scala.collection.mutable

/** A repository on GitHub (or GitHub Enterprise) and the base URL of its REST API */
case class GitHubRepo(apiUrl: String, owner: String, name: String):
  /** The URL of `path` under the repository's Git Database API */
  def git(path: String): String = s"${apiUrl.stripSuffix("/")}/repos/${owner}/${name}/git/${path}"

object GitHubRepo:
  /**
    * The repository `url` names: `https://host/owner/repo(.git)`, `host/owner/repo`, or
    * `git@host:owner/repo.git`. `apiUrl` overrides the API's base, which is
    * `https://api.github.com` for github.com and `https://<host>/api/v3` (GitHub Enterprise) for
    * any other host
    */
  def parse(url: String, apiUrl: Option[String] = None): GitHubRepo =
    val noScheme =
      url.indexOf("://") match
        case -1 =>
          // scp-like `git@host:owner/repo`
          val at    = url.indexOf('@')
          val colon = url.indexOf(':')
          if colon > 0 && (at < 0 || at < colon) then
            url.substring(at + 1).replaceFirst(":", "/")
          else
            url
        case i =>
          url.substring(i + 3)
    val parts = noScheme.split('@').last.stripSuffix("/").split('/').filter(_.nonEmpty)
    if parts.length < 3 then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Not a GitHub repository URL (host/owner/repo): ${GitRemote.redact(url)}")
    val host = parts.head.toLowerCase
    val api  = apiUrl.getOrElse(
      if host == "github.com" || host == "www.github.com" then
        "https://api.github.com"
      else
        s"https://${host}/api/v3"
    )
    GitHubRepo(api, parts(parts.length - 2), parts.last.stripSuffix(".git"))

end GitHubRepo

/**
  * A git remote reached through GitHub's Git Database API: refs, commits, trees, and blobs, with no
  * clone and no `git` binary, so it runs wherever uni's HTTP client does. A push uploads only the
  * blobs the remote doesn't hold, writes each tree with `base_tree`, and moves the branch as a
  * compare-and-swap. Writes are paced by [[GitHubHttp]] to GitHub's limit of about 80 a minute.
  *
  * Commit times come back from the API in UTC, so an imported commit's author and committer lines
  * carry `+0000` whatever zone the commit was made in
  */
class GitHubRemote(location: String, repo: GitHubRepo, http: GitHubHttp)
    extends GitRemote
    with LogSupport:
  override val url: String = GitRemote.redact(location)

  private case class CommitInfo(
      sha: GitSha,
      tree: GitSha,
      parents: Seq[GitSha],
      author: GitIdent,
      committer: GitIdent,
      message: String
  )

  private val commits = mutable.Map.empty[GitSha, CommitInfo]
  private val trees   = mutable.Map.empty[GitSha, Map[String, (GitMode, GitSha)]]
  // Blobs the remote holds: seen in a tree read or uploaded
  private val blobs = mutable.Set.empty[GitSha]

  private def str(o: JSONObject, key: String): String =
    o.get(key) match
      case Some(JSONString(s)) =>
        s
      case _ =>
        throw StatusCode.UNEXPECTED_STATE.newException(s"GitHub answered without ${key}")

  private def obj(o: JSONObject, key: String): JSONObject =
    o.get(key) match
      case Some(x: JSONObject) =>
        x
      case _ =>
        throw StatusCode.UNEXPECTED_STATE.newException(s"GitHub answered without ${key}")

  private def arr(o: JSONObject, key: String): Seq[JSONValue] =
    o.get(key) match
      case Some(JSONArray(v)) =>
        v
      case _ =>
        Nil

  private def refPath(branch: String): String = s"refs/heads/${branch}"

  // In a URL, a branch such as fix#12 would name another one
  private def encodedRef(branch: String): String =
    val b = StringBuilder("heads/")
    branch
      .getBytes(StandardCharsets.UTF_8)
      .foreach { x =>
        val c = (x & 0xff).toChar
        if c < 0x80 && (c.isLetterOrDigit || "/-._~".contains(c)) then
          b += c
        else
          b ++= f"%%${c.toInt}%02X"
      }
    b.result()

  override def readRef(branch: String): Option[GitSha] =
    val u = repo.git(s"ref/${encodedRef(branch)}")
    val r = http.send(HttpMethod.GET, u)
    r.statusCode match
      // 409: an empty repository has no refs
      case 404 | 409 =>
        None
      case _ if r.isSuccessful =>
        Some(GitSha(str(obj(GitHubHttp.parseObject(r), "object"), "sha")))
      case _ =>
        throw GitHubHttp.failure(HttpMethod.GET, u, r)

  private def commit(sha: GitSha): CommitInfo = commits.getOrElseUpdate(
    sha, {
      val o                            = http.json(HttpMethod.GET, repo.git(s"commits/${sha.hex}"))
      def ident(key: String): GitIdent =
        val p           = obj(o, key)
        val (epoch, tz) = GitHubRemote.parseDate(str(p, "date"))
        GitIdent(str(p, "name"), str(p, "email"), epoch, tz)
      CommitInfo(
        sha,
        GitSha(str(obj(o, "tree"), "sha")),
        arr(o, "parents").collect { case p: JSONObject =>
          GitSha(str(p, "sha"))
        },
        ident("author"),
        ident("committer"),
        str(o, "message")
      )
    }
  )

  override def firstParents(tip: GitSha): Iterator[GitLogEntry] =
    Iterator.unfold(Option(tip)) { next =>
      next.map { sha =>
        val c = commit(sha)
        (GitLogEntry(c.sha, c.parents, c.message), c.parents.headOption)
      }
    }

  /** The files of tree `sha` by path: mode and object (blobs, symlinks, and submodules) */
  private def flatTree(sha: GitSha): Map[String, (GitMode, GitSha)] = trees.getOrElseUpdate(
    sha, {
      val o     = http.json(HttpMethod.GET, repo.git(s"trees/${sha.hex}?recursive=1"))
      val files =
        if o.get("truncated").contains(JSONBoolean(true)) then
          walkTree(sha, "")
        else
          entriesOf(o, "")
      files.foreach((_, e) =>
        if e._1 != GitMode.Gitlink then
          blobs += e._2
      )
      files
    }
  )

  private def entriesOf(o: JSONObject, prefix: String): Map[String, (GitMode, GitSha)] =
    arr(o, "tree")
      .collect {
        case e: JSONObject if !e.get("type").contains(JSONString("tree")) =>
          s"${prefix}${str(e, "path")}" -> (GitMode.of(str(e, "mode")), GitSha(str(e, "sha")))
      }
      .toMap

  // A tree too large for one recursive read, one level at a time
  private def walkTree(sha: GitSha, prefix: String): Map[String, (GitMode, GitSha)] =
    val o        = http.json(HttpMethod.GET, repo.git(s"trees/${sha.hex}"))
    val subtrees = arr(o, "tree").collect {
      case e: JSONObject if e.get("type").contains(JSONString("tree")) =>
        walkTree(GitSha(str(e, "sha")), s"${prefix}${str(e, "path")}/")
    }
    subtrees.foldLeft(entriesOf(o, prefix))(_ ++ _)

  private def filesOf(commitSha: Option[GitSha]): Map[String, (GitMode, GitSha)] =
    commitSha.fold(Map.empty)(c => flatTree(commit(c).tree))

  override def fetch(after: Option[GitSha], tip: GitSha): Seq[GitStreamCommand] =
    val chain = firstParents(tip).takeWhile(e => !after.contains(e.sha)).toSeq.reverse
    chain.map { e =>
      val c      = commit(e.sha)
      val before = filesOf(c.parents.headOption)
      val now    = flatTree(c.tree)
      // Deletes first, so a file that became a folder is gone before the folder's files land
      val deletes = before.keySet.diff(now.keySet).toSeq.sorted.map(GitFileChange.Delete(_))
      val puts    = now
        .toSeq
        .filter((p, e) => !before.get(p).contains(e))
        .sortBy(_._1)
        .map { case (p, (mode, sha)) =>
          GitFileChange.Modify(mode, GitDataRef.Object(sha), p)
        }
      GitStreamCommand.Commit(
        refPath("wvlet"),
        None,
        Some(c.sha),
        Some(c.author),
        c.committer,
        c.message,
        c.parents.headOption.map(GitCommitRef.Object(_)),
        c.parents.drop(1).map(GitCommitRef.Object(_)),
        deletes ++ puts
      )
    }

  override def files(sha: GitSha): Map[String, (GitMode, GitSha)] = filesOf(Some(sha))

  override def readBlob(sha: GitSha): Array[Byte] =
    val o       = http.json(HttpMethod.GET, repo.git(s"blobs/${sha.hex}"))
    val content = str(o, "content")
    o.get("encoding") match
      case Some(JSONString("base64")) =>
        java.util.Base64.getMimeDecoder.decode(content)
      case _ =>
        content.getBytes(StandardCharsets.UTF_8)

  private def uploadBlob(bytes: Array[Byte]): GitSha =
    val sha = GitObjects.blobSha(bytes)
    if !blobs(sha) then
      val o = write(
        "blobs",
        JSONObject(
          Seq(
            "content"  -> JSONString(java.util.Base64.getEncoder.encodeToString(bytes)),
            "encoding" -> JSONString("base64")
          )
        )
      )
      val written = GitSha(str(o, "sha"))
      if written != sha then
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(s"GitHub stored blob ${written} for content whose id is ${sha}")
      blobs += sha
    sha

  // A content-creating request; an empty repository refuses them all
  private def write(path: String, body: JSONValue): JSONObject =
    val u = repo.git(path)
    val r = http.send(HttpMethod.POST, u, Some(body.toJSON.getBytes(StandardCharsets.UTF_8)))
    if r.statusCode == 409 then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"${url} is an empty repository, which GitHub's Git Database API can't write to: " +
            "push a first commit with git, or sync with --via git"
        )
    if !r.isSuccessful then
      throw GitHubHttp.failure(HttpMethod.POST, u, r)
    GitHubHttp.parseObject(r)

  private def identJson(i: GitIdent): JSONObject = JSONObject(
    Seq(
      "name"  -> JSONString(i.name),
      "email" -> JSONString(i.email),
      "date"  -> JSONString(GitHubRemote.formatDate(i.epochSeconds, i.tz))
    )
  )

  override def push(
      branch: String,
      commands: Seq[GitStreamCommand],
      tipMark: Int,
      expected: Option[GitSha]
  ): GitPushResult =
    val current = readRef(branch)
    if current != expected then
      return GitPushResult.Rejected(
        s"${url} ${branch} is at ${current.fold("nothing")(_.hex)}, not ${expected.fold("nothing")(
            _.hex
          )}: fetch first"
      )
    val marks     = mutable.Map.empty[Int, GitSha]
    val markBlobs = mutable.Map.empty[Int, GitSha]
    val states    = mutable.Map.empty[GitSha, (GitSha, Map[String, (GitMode, GitSha)])]
    def commitOf(r: GitCommitRef): GitSha =
      r match
        case GitCommitRef.Mark(m) =>
          marks.getOrElse(
            m,
            throw StatusCode.INVALID_ARGUMENT.newException(s"No commit has mark :${m}")
          )
        case GitCommitRef.Object(sha) =>
          sha
        case GitCommitRef.Ref(name) =>
          throw StatusCode.INVALID_ARGUMENT.newException(s"Can't push a commit on ref ${name}")
    def stateOf(c: GitSha): (GitSha, Map[String, (GitMode, GitSha)]) = states.getOrElseUpdate(
      c, {
        val t = commit(c).tree
        (t, flatTree(t))
      }
    )
    commands.foreach {
      case GitStreamCommand.Blob(m, _, data) =>
        val sha = uploadBlob(data)
        m.foreach(markBlobs(_) = sha)
      case c: GitStreamCommand.Commit =>
        val parents          = (c.from.toSeq ++ c.merges).map(commitOf)
        val (baseTree, base) =
          c.from.map(r => stateOf(commitOf(r))) match
            case Some((t, f)) =>
              (Some(t), f)
            case None =>
              (None, Map.empty[String, (GitMode, GitSha)])
        val files                         = mutable.Map.from(base)
        def under(p: String): Seq[String] =
          files.keys.filter(k => k == p || k.startsWith(s"${p}/")).toSeq
        c.changes
          .foreach {
            case GitFileChange.Modify(mode, data, path) =>
              val sha =
                data match
                  case GitDataRef.Inline(b) =>
                    uploadBlob(b)
                  case GitDataRef.Mark(m) =>
                    markBlobs.getOrElse(
                      m,
                      throw StatusCode.INVALID_ARGUMENT.newException(s"No blob has mark :${m}")
                    )
                  case GitDataRef.Object(sha) =>
                    sha
              under(path).foreach(files.remove)
              // A file where a folder of the path now goes is replaced by it
              path
                .split('/')
                .inits
                .drop(1)
                .filter(_.nonEmpty)
                .foreach(a => files.remove(a.mkString("/")))
              files(path) = (mode, sha)
            case GitFileChange.Delete(path) =>
              under(path).foreach(files.remove)
            case GitFileChange.Rename(from, to) =>
              files.remove(from).foreach(files(to) = _)
            case GitFileChange.Copy(from, to) =>
              files.get(from).foreach(files(to) = _)
            case GitFileChange.DeleteAll =>
              files.clear()
          }
        val now  = files.toMap
        val tree = GitObjects.buildTree(now.map((p, e) => (p, e._1, e._2)))
        if !baseTree.contains(tree) then
          val changed = now
            .toSeq
            .filter((p, e) => !base.get(p).contains(e))
            .sortBy(_._1)
            .map { case (p, (mode, sha)) =>
              JSONObject(
                Seq(
                  "path" -> JSONString(p),
                  "mode" -> JSONString(GitHubRemote.modeOf(mode)),
                  "type" ->
                    JSONString(
                      if mode == GitMode.Gitlink then
                        "commit"
                      else
                        "blob"
                    ),
                  "sha" -> JSONString(sha.hex)
                )
              )
            }
          val removed = base
            .keySet
            .diff(now.keySet)
            .toSeq
            .sorted
            .map { p =>
              JSONObject(
                Seq(
                  "path" -> JSONString(p),
                  "mode" -> JSONString(GitHubRemote.modeOf(base(p)._1)),
                  "type" ->
                    JSONString(
                      if base(p)._1 == GitMode.Gitlink then
                        "commit"
                      else
                        "blob"
                    ),
                  "sha" -> JSONNull()
                )
              )
            }
          val body = JSONObject(
            baseTree.map(t => "base_tree" -> JSONString(t.hex)).toSeq :+
              ("tree" -> JSONArray((removed ++ changed).toIndexedSeq))
          )
          val written = GitSha(str(write("trees", body), "sha"))
          if written != tree then
            throw StatusCode
              .UNEXPECTED_STATE
              .newException(s"GitHub wrote tree ${written} where ${tree} was expected")
        end if
        val author = c.author.getOrElse(c.committer)
        val o      = write(
          "commits",
          JSONObject(
            Seq(
              "message"   -> JSONString(c.message),
              "tree"      -> JSONString(tree.hex),
              "parents"   -> JSONArray(parents.map(p => JSONString(p.hex)).toIndexedSeq),
              "author"    -> identJson(author),
              "committer" -> identJson(c.committer)
            )
          )
        )
        val sha   = GitSha(str(o, "sha"))
        val local = GitObjects.commitSha(GitCommit(tree, parents, author, c.committer, c.message))
        if sha != local then
          warn(s"GitHub wrote commit ${sha} where git would write ${local}")
        c.mark.foreach(marks(_) = sha)
        states(sha) = (tree, now)
        commits(sha) = CommitInfo(sha, tree, parents, author, c.committer, c.message)
      case GitStreamCommand.Reset(_, _) | GitStreamCommand.Feature(_) |
          GitStreamCommand.Progress(_) | GitStreamCommand.Done =>
      case t: GitStreamCommand.Tag =>
        throw StatusCode.NOT_IMPLEMENTED.newException(s"Can't push tag ${t.name} through the API")
    }
    val tip = marks.getOrElse(
      tipMark,
      throw StatusCode.INVALID_ARGUMENT.newException(s"No commit has mark :${tipMark}")
    )
    moveRef(branch, tip, expected) match
      case Some(reason) =>
        GitPushResult.Rejected(reason)
      case None =>
        GitPushResult.Pushed(marks.toMap)

  end push

  // Moves `branch` to `tip`: creates it when `expected` is None, else a fast-forward only, which
  // fails when someone pushed after the check. Returns why it was refused
  private def moveRef(branch: String, tip: GitSha, expected: Option[GitSha]): Option[String] =
    val (method, u, body) =
      expected match
        case None =>
          (
            HttpMethod.POST,
            repo.git("refs"),
            JSONObject(Seq("ref" -> JSONString(refPath(branch)), "sha" -> JSONString(tip.hex)))
          )
        case Some(_) =>
          (
            HttpMethod.PATCH,
            repo.git(s"refs/${encodedRef(branch)}"),
            JSONObject(Seq("sha" -> JSONString(tip.hex), "force" -> JSONBoolean(false)))
          )
    val r = http.send(method, u, Some(body.toJSON.getBytes(StandardCharsets.UTF_8)))
    if r.isSuccessful then
      None
    else if (r.statusCode == 422 || r.statusCode == 409) && readRef(branch).contains(tip) then
      // A retry of an update whose answer was lost
      None
    else if r.statusCode == 422 || r.statusCode == 409 then
      Some(s"HTTP ${r.statusCode}${GitHubHttp.messageOf(r).fold("")(m => s": ${m}")}")
    else
      throw GitHubHttp.failure(method, u, r)

end GitHubRemote

object GitHubRemote:
  /** The mode text the API takes for a tree entry */
  def modeOf(m: GitMode): String =
    m match
      case GitMode.Tree =>
        "040000"
      case other =>
        other.octal

  /** `2026-12-18T09:30:00+09:00` for `epochSeconds` in zone `tz` (`+0900`) */
  def formatDate(epochSeconds: Long, tz: String): String =
    val sign =
      if tz.startsWith("-") then
        -1
      else
        1
    val digits = tz.dropWhile(c => c == '+' || c == '-')
    val offset =
      if digits.length == 4 then
        sign * (digits.take(2).toInt * 60 + digits.drop(2).toInt)
      else
        0
    val local     = epochSeconds + offset * 60L
    val days      = Math.floorDiv(local, 86400L)
    val secs      = Math.floorMod(local, 86400L)
    val (y, m, d) = civil(days)
    val zone      =
      if offset == 0 then
        "Z"
      else
        f"${
            if offset < 0 then
              "-"
            else
              "+"
          }${offset.abs / 60}%02d:${offset.abs % 60}%02d"
    f"${y}%04d-${m}%02d-${d}%02dT${secs / 3600}%02d:${secs % 3600 / 60}%02d:${secs % 60}%02d${zone}"

  /** The epoch seconds and git zone (`+0900`) of an ISO-8601 time the API answers */
  def parseDate(s: String): (Long, String) =
    val Pattern =
      """(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.\d+)?(Z|[+-]\d{2}:?\d{2})""".r
    s.trim match
      case Pattern(y, mo, d, h, mi, se, zone) =>
        val offset =
          if zone == "Z" then
            0
          else
            val digits = zone.drop(1).replace(":", "")
            val v      = digits.take(2).toInt * 60 + digits.drop(2).toInt
            if zone.startsWith("-") then
              -v
            else
              v
        val local =
          days(y.toInt, mo.toInt, d.toInt) * 86400L + h.toInt * 3600L + mi.toInt * 60L + se.toInt
        val tz =
          f"${
              if offset < 0 then
                "-"
              else
                "+"
            }${offset.abs / 60}%02d${offset.abs % 60}%02d"
        (local - offset * 60L, tz)
      case _ =>
        throw StatusCode.UNEXPECTED_STATE.newException(s"Not an ISO-8601 time: ${s}")

  // Days since 1970-01-01 of a proleptic Gregorian date, and back (Howard Hinnant's algorithms)
  private def days(y0: Int, m: Int, d: Int): Long =
    val y =
      if m <= 2 then
        y0 - 1
      else
        y0
    val era = Math.floorDiv(y, 400)
    val yoe = y - era * 400
    val mp  = (m + 9) % 12
    val doy = (153 * mp + 2) / 5 + d - 1
    val doe = yoe * 365 + yoe / 4 - yoe / 100 + doy
    era * 146097L + doe - 719468L

  private def civil(z0: Long): (Long, Int, Int) =
    val z   = z0 + 719468L
    val era = Math.floorDiv(z, 146097L)
    val doe = z - era * 146097L
    val yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365
    val doy = doe - (365 * yoe + yoe / 4 - yoe / 100)
    val mp  = (5 * doy + 2) / 153
    val d   = (doy - (153 * mp + 2) / 5 + 1).toInt
    val m   =
      (
        if mp < 10 then
          mp + 3
        else
          mp - 9
      ).toInt
    val y =
      yoe + era * 400 + (
        if m <= 2 then
          1
        else
          0
      )
    (y, m, d)

end GitHubRemote
