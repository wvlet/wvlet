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

/**
  * A parsed remote path. Requests are sent to what was parsed ([[url]]), never to the original
  * text, so that the policy and the HTTP client can't read one URL in two ways.
  *
  * @param scheme
  *   lower case
  * @param host
  *   the host in lower case, or the bucket of an object store path as written
  * @param port
  *   the port, with the scheme's default filled in; 0 for an object store
  * @param path
  *   an http(s) path as written, starting with `/`; `/` and the key for an object store
  * @param query
  *   the query string of a redirect target. Never printed
  */
final class RemoteLocation private (
    val scheme: String,
    val host: String,
    val port: Int,
    val path: String,
    private val query: Option[String]
):
  def isHttp: Boolean = RemoteLocation.isHttpScheme(scheme)

  /** The scheme that names its kind of store: `azure://` and `az://` paths are the same */
  def storeScheme: String =
    if scheme == "azure" then
      "az"
    else
      scheme

  /** Whether the host is this machine, the only one that plain http may read from */
  def isLoopback: Boolean = RemoteLocation.loopbackHosts.contains(host)

  /** The location without its query string, for messages and cache keys */
  def display: String =
    if isHttp then
      val p =
        if port == RemoteLocation.defaultPort(scheme) then
          ""
        else
          s":${port}"
      s"${scheme}://${host}${p}${path}"
    else
      s"${scheme}://${host}${path}"

  /** The URL to send a request to, with the query string. Never print it */
  def url: String = s"${display}${query.map(q => s"?${q}").getOrElse("")}"

  /**
    * Where a redirect from here leads. It may carry a query string (a signed storage URL), and may
    * not go from https to http
    */
  def redirectTo(location: String): RemoteLocation =
    val target =
      if RemoteLocation.hasScheme(location) then
        location
      else if location.startsWith("//") then
        s"${scheme}:${location}"
      else
        val origin = display.dropRight(path.length)
        if location.startsWith("?") then
          s"${origin}${path}${location}"
        else if location.startsWith("/") then
          s"${origin}${location}"
        else
          s"${origin}${path.substring(0, path.lastIndexOf('/') + 1)}${location}"
    val to = RemoteLocation.parse(target, allowQuery = true)
    if !to.isHttp || scheme == "https" && to.scheme != "https" then
      throw StatusCode
        .PERMISSION_DENIED
        .newException(s"${display} redirects to ${to.scheme}, which is not followed")
    to

  override def toString: String = display

end RemoteLocation

object RemoteLocation:
  private val loopbackHosts = Set("localhost", "127.0.0.1", "[::1]")

  private def isHttpScheme(s: String): Boolean = s == "http" || s == "https"

  private def defaultPort(scheme: String): Int =
    if scheme == "https" then
      443
    else
      80

  private def hasScheme(s: String): Boolean =
    val i = s.indexWhere(c => c == ':' || c == '/' || c == '?' || c == '#')
    i > 0 && s.charAt(i) == ':'

  private def isAlnum(c: Char): Boolean =
    c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'

  private def isHex(c: Char): Boolean =
    c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F'

  /**
    * Parse a remote path, rejecting what could be read in two ways: user info, `.` and `..`
    * segments (also percent-encoded), and characters that a URL must encode. An http(s) path with a
    * query string is rejected too, unless `allowQuery`
    */
  def parse(text: String, allowQuery: Boolean = false): RemoteLocation =
    def invalid(why: String): Nothing =
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Invalid remote path ${UrlRedaction.redactUrl(text)}: ${why}")
    val i = text.indexOf("://")
    if i <= 0 then
      invalid("expected <scheme>://<host>/<path>")
    val scheme = text.substring(0, i).toLowerCase
    if !scheme.forall(c => isAlnum(c) || c == '+' || c == '-' || c == '.') then
      invalid("not a URL scheme")
    val rest     = text.substring(i + 3)
    val http     = isHttpScheme(scheme)
    val queryPos =
      if http then
        rest.indexWhere(c => c == '?' || c == '#')
      else
        -1
    val (noQuery, query) =
      if queryPos < 0 then
        (rest, None)
      else if !allowQuery then
        invalid("a URL with a query string (such as a presigned URL) is not supported yet")
      else
        val q = rest.substring(queryPos + 1).takeWhile(_ != '#')
        if rest.charAt(queryPos) == '#' then
          (rest.substring(0, queryPos), None)
        else
          (rest.substring(0, queryPos), Some(q))
    val slash             = noQuery.indexOf('/')
    val (authority, path) =
      if slash < 0 then
        (noQuery, "/")
      else
        (noQuery.substring(0, slash), noQuery.substring(slash))
    if authority.contains('@') then
      invalid("user info in a URL is not supported")
    checkPath(path, http, invalid)
    if !query.forall(_.forall(c => isAlnum(c) || httpPathSymbols(c) || c == '?')) then
      invalid("the query string has characters that a URL must encode")
    if http then
      val (host, port) = hostAndPort(authority, defaultPort(scheme), invalid)
      RemoteLocation(scheme, host, port, path, query)
    else
      // A bucket becomes part of a host name, so it may hold nothing that ends one
      if authority.isEmpty || !isAlnum(authority.charAt(0)) ||
        !authority.forall(c => isAlnum(c) || c == '.' || c == '-' || c == '_') ||
        authority.contains("..")
      then
        invalid("not a bucket name")
      RemoteLocation(scheme, authority, 0, path, None)

  end parse

  private def hostAndPort(
      authority: String,
      default: Int,
      invalid: String => Nothing
  ): (String, Int) =
    val hostEnd =
      if authority.startsWith("[") then
        authority.indexOf(']') + 1
      else
        authority.indexOf(':') match
          case -1 =>
            authority.length
          case n =>
            n
    val host  = authority.substring(0, hostEnd)
    val valid =
      if host.startsWith("[") then
        host.length > 2 &&
        host.substring(1, host.length - 1).forall(c => isHex(c) || c == ':' || c == '.')
      else
        host.nonEmpty && host.forall(c => isAlnum(c) || c == '.' || c == '-' || c == '_')
    if !valid then
      invalid("not a host name")
    val portText = authority.substring(hostEnd)
    val port     =
      if portText.isEmpty then
        default
      else
        Some(portText)
          .filter(p =>
            p.startsWith(":") && p.length <= 6 && p.drop(1).forall(c => c >= '0' && c <= '9')
          )
          .flatMap(_.drop(1).toIntOption)
          .filter(p => p > 0 && p < 65536)
          .getOrElse(invalid("not a port number"))
    (host.toLowerCase, port)

  end hostAndPort

  private val httpPathSymbols = "-._~!$&'()*+,;=:@/%{}[]".toSet

  // Each decoding reads the whole path, and a name that is encoded for a URL of a URL has two or three
  private val MaxEncodings = 8

  private def checkPath(path: String, http: Boolean, invalid: String => Nothing): Unit =
    if path.exists(c => c < ' ' || c == 127) then
      invalid("control characters are not allowed")
    if http && !path.forall(c => isAlnum(c) || httpPathSymbols(c)) then
      invalid("the path has characters that a URL must percent-encode")
    // Servers and proxies decode a path once or more: no decoding of it may climb or add a segment
    var decoded = path
    var levels  = 0
    var again   = true
    while again do
      if levels > MaxEncodings then
        invalid(s"the path is percent-encoded more than ${MaxEncodings} times")
      levels += 1
      if hasDotSegment(decoded) then
        invalid("'.' and '..' path segments are not allowed")
      val next = decodeAscii(decoded)
      // An object key is sent encoded and decoded once, and a Hive partition value has its slashes
      // encoded (`path=a%2Fb`)
      if http && (
          next.count(_ == '/') != decoded.count(_ == '/') || next.contains('\\') ||
            next.exists(c => c < ' ')
        )
      then
        invalid("encoded path separators and control characters are not allowed")
      again = next != decoded
      decoded = next

  // `..;x` too: some servers drop path parameters before resolving a path
  private def hasDotSegment(path: String): Boolean = path
    .split('/')
    .exists { s =>
      val name = s.takeWhile(_ != ';')
      name == "." || name == ".."
    }

  // Percent-decode the ASCII characters, which are all that separates or climbs a path
  private def decodeAscii(s: String): String =
    if !s.contains('%') then
      s
    else
      val b = StringBuilder()
      var i = 0
      while i < s.length do
        val c = s.charAt(i)
        if c == '%' && i + 2 < s.length && isHex(s.charAt(i + 1)) && isHex(s.charAt(i + 2)) &&
          s.charAt(i + 1) < '8'
        then
          b.append(Integer.parseInt(s.substring(i + 1, i + 3), 16).toChar)
          i += 3
        else
          b.append(c)
          i += 1
      b.toString

end RemoteLocation
