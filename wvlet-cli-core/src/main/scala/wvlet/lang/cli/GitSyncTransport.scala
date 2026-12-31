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
import wvlet.lang.engine.catalog.lstore.git.GitHubHttp
import wvlet.lang.engine.catalog.lstore.git.GitHubPacing
import wvlet.lang.engine.catalog.lstore.git.GitHubRemote
import wvlet.lang.engine.catalog.lstore.git.GitHubRepo
import wvlet.lang.engine.catalog.lstore.git.GitLfs
import wvlet.lang.engine.catalog.lstore.git.GitLfsClient
import wvlet.lang.engine.catalog.lstore.git.GitRemote
import wvlet.uni.io.IOPath

/** How `wvlet workspace sync` reaches a git remote and its LFS server */
object GitSyncTransport:
  /** The two transports: the `git` command over a local mirror, or GitHub's Git Database API */
  enum Via:
    case Git,
      Api

  /** Whether GITHUB_TOKEN may go to `url`'s host: github.com, or a host named as GitHub */
  def isGitHub(url: String, via: Option[String], apiUrl: Option[String]): Boolean =
    val host = GitHubHttp.hostOf(url)
    host == "github.com" || host == "www.github.com" || apiUrl.isDefined ||
    via.exists(_.trim.equalsIgnoreCase("api"))

  /**
    * `--via`: `git` or `api`, else git when a `git` binary runs here, else the API, which is chosen
    * on its own only for a GitHub remote, so the token never goes to a host that isn't GitHub
    */
  def viaOf(
      via: Option[String],
      gitAvailable: => Boolean,
      url: String = "github.com",
      apiUrl: Option[String] = None
  ): Via =
    via.map(_.trim.toLowerCase) match
      case Some("git") =>
        Via.Git
      case Some("api") =>
        Via.Api
      case Some(other) =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"--via is git or api, not ${other}")
      case None =>
        if gitAvailable then
          Via.Git
        else if isGitHub(url, None, apiUrl) then
          Via.Api
        else
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"No git command here, and ${GitRemote.redact(url)} isn't on github.com: " +
                "pass --via api with --api-url for GitHub Enterprise, or install git"
            )

  /** A remote given as `github.com/org/repo` is its HTTPS URL, which both transports take */
  def normalize(url: String): String =
    if url.startsWith("github.com/") then
      s"https://${url}"
    else
      url

  /**
    * The remote at `url` over `via`. `token` (GITHUB_TOKEN) authorizes API requests; it is sent in
    * a header only, never stored
    */
  def remote(
      url: String,
      via: Via,
      apiUrl: Option[String],
      token: Option[String],
      mirrors: IOPath,
      pacing: GitHubPacing = GitHubPacing()
  ): GitRemote =
    via match
      case Via.Git =>
        LocalGitRemote(url, mirrors)
      case Via.Api =>
        GitHubRemote(
          url,
          GitHubRepo.parse(url, apiUrl),
          GitHubHttp(token.map(GitHubHttp.bearer), pacing)
        )

  /**
    * The LFS server of remote `url`: `lfsUrl`, else git's default endpoint for the URL. The token
    * goes only to a GitHub remote's own endpoint
    */
  def lfs(
      url: String,
      lfsUrl: Option[String],
      token: Option[String],
      gitHub: Boolean
  ): Option[GitLfs] = lfsUrl
    .map(GitRemote.redact)
    .orElse(GitLfs.endpointOf(url))
    .map { endpoint =>
      val trusted =
        gitHub &&
          GitLfs
            .endpointOf(url)
            .exists(d => GitHubHttp.originOf(d) == GitHubHttp.originOf(endpoint))
      val auth = token.filter(_ => trusted).map(t => GitHubHttp.basic("x-access-token", t))
      GitLfsClient(endpoint, GitHubHttp(auth, GitHubPacing().withWriteIntervalMillis(0)))
    }

  /** A size in bytes: `52428800`, `50MB`, `512k`, or `1G` (powers of 1024) */
  def parseSize(s: String): Long =
    val Pattern = """(?i)\s*(\d+)\s*(k|kb|m|mb|g|gb|b)?\s*""".r
    s match
      case Pattern(n, unit) =>
        val scale =
          Option(unit).map(_.toLowerCase.take(1)) match
            case Some("k") =>
              1024L
            case Some("m") =>
              1024L * 1024
            case Some("g") =>
              1024L * 1024 * 1024
            case _ =>
              1L
        n.toLongOption.filter(_ <= Long.MaxValue / scale).getOrElse(throw notSize(s)) * scale
      case _ =>
        throw notSize(s)

  private def notSize(s: String) = StatusCode
    .INVALID_ARGUMENT
    .newException(s"Not a size (like 50MB): ${s}")

end GitSyncTransport
