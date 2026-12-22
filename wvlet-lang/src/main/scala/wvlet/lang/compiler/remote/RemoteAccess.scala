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
package wvlet.lang.compiler.remote

import wvlet.lang.api.StatusCode
import wvlet.lang.api.UrlRedaction

/** Which remote paths (`https://…`, `s3://…`) this process may read */
sealed trait RemoteAccessPolicy:
  def allows(l: RemoteLocation): Boolean

  private[remote] def whyDenied: String

object RemoteAccessPolicy:
  /**
    * For a process that reads on behalf of its own user (the command line, the embedded API): every
    * path, but plain http only on this machine
    */
  case object Open extends RemoteAccessPolicy:
    override def allows(l: RemoteLocation): Boolean = l.scheme != "http" || l.isLoopback
    override private[remote] def whyDenied: String  =
      "plain http is read only from localhost; use https"

  /** For a server, which reads on behalf of others: only the paths under `prefixes` */
  final class AllowPrefixes private[RemoteAccessPolicy] (prefixes: Seq[RemoteLocation])
      extends RemoteAccessPolicy:
    /** The prefixes, from which [[allowPrefixes]] makes this policy in another process */
    def paths: Seq[String] = prefixes.map(_.display)

    override def allows(l: RemoteLocation): Boolean = prefixes.exists(p =>
      p.scheme == l.scheme && p.host == l.host && p.port == l.port && l.path.startsWith(p.path)
    )

    override private[remote] def whyDenied: String =
      "this server reads only the remote paths its operator allows (wvlet server --allow-remote)"

    override def toString: String = prefixes.map(_.display).mkString(", ")

  /**
    * A policy allowing the paths under `prefixes`, such as `s3://bucket/sales/` or
    * `https://data.example.com/`; nothing remote when empty. A prefix ends with `/`, so that
    * `s3://bucket/sales` can't also allow `s3://bucket/sales-private/`
    *
    * @throws wvlet.lang.api.WvletLangException
    *   INVALID_ARGUMENT for a prefix that isn't one
    */
  def allowPrefixes(prefixes: Seq[String]): AllowPrefixes = AllowPrefixes(
    prefixes.map { p =>
      def invalid(why: String): Nothing =
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Invalid --allow-remote prefix ${UrlRedaction.redactUrl(p)}: ${why}")
      val l = RemoteLocation.parse(p)
      if !Open.allows(l) then
        invalid(Open.whyDenied)
      if l.path.exists(c => c == '*' || c == '?' || c == '{' || c == '[') then
        invalid("a prefix has no glob characters")
      if !l.path.endsWith("/") then
        invalid("it must end with /")
      l
    }
  )

end RemoteAccessPolicy

/**
  * The process's [[RemoteAccessPolicy]]. Every place that opens a remote path asks it, so a session
  * or a connector can't choose another one: a server sets it before it runs any query.
  */
object RemoteAccess:
  @volatile
  private var processPolicy: RemoteAccessPolicy = RemoteAccessPolicy.Open

  /** The policy in effect */
  def policy: RemoteAccessPolicy = processPolicy

  /** Set the policy of the process, as a server does at startup */
  def setProcessPolicy(p: RemoteAccessPolicy): Unit = processPolicy = p

  /** Whether `path` names something remote */
  def isRemote(path: String): Boolean = path.contains("://")

  /** The location of the remote path `path`, or an error when this process may not read it */
  def check(path: String): RemoteLocation = check(RemoteLocation.parse(path))

  /** `l`, or PERMISSION_DENIED when this process may not read it */
  def check(l: RemoteLocation): RemoteLocation = check(l, processPolicy)

  /** `l`, or PERMISSION_DENIED when `p` doesn't allow it */
  def check(l: RemoteLocation, p: RemoteAccessPolicy): RemoteLocation =
    if p.allows(l) then
      l
    else
      throw StatusCode
        .PERMISSION_DENIED
        .newException(s"Reading ${l.display} is not allowed: ${p.whyDenied}")

  /**
    * Check a file reference of a query, which may run on another engine (DuckDB, Trino) that opens
    * the path itself. With the open policy, what that engine accepts is up to it
    */
  def checkReference(path: String): Unit =
    if isRemote(path) && (processPolicy ne RemoteAccessPolicy.Open) then
      check(path)

  /** Check a file that a statement writes: the policy of a server is about reading */
  def checkWrite(path: String): Unit =
    if isRemote(path) && (processPolicy ne RemoteAccessPolicy.Open) then
      throw StatusCode
        .PERMISSION_DENIED
        .newException("This server writes no remote path: " + UrlRedaction.redactUrl(path))

end RemoteAccess
