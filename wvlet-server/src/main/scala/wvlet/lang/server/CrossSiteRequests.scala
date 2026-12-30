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

import wvlet.uni.http.HttpMethod
import wvlet.uni.http.Request
import wvlet.uni.http.RxHttpHandler
import wvlet.uni.http.ServiceStatus
import wvlet.uni.rx.Rx

import java.net.URI
import java.util.Locale
import scala.util.Try

/**
  * Refuses the POST requests, and those to the Iceberg catalog, which may write metadata, that a
  * browser sends for a page of another site. Such a page can't read the answer, but a loopback
  * server without a token would still run its request as the admin. Only browsers send the headers
  * checked here, and a page can't set them, so other clients pass
  */
object CrossSiteRequests:

  /** Answer 403 to a cross-site POST, before anyone reads its body or its token */
  def refuse(handler: RxHttpHandler, allowedHosts: Seq[String]): RxHttpHandler =
    request =>
      if (request.method == HttpMethod.POST || IcebergHttpApi.handles(request.path)) &&
        isCrossSite(request, allowedHosts)
      then
        Rx.single(
          ServiceStatus
            .PERMISSION_DENIED_U14
            .newException(
              "Requests from web pages of other sites are refused. If this is the server's own " +
                "web UI behind a proxy, start the server with --allowed-host <its public name>"
            )
            .toResponse
        )
      else
        handler.handle(request)

  /**
    * Whether a browser sent the request for a page that isn't the server's own. Its
    * `Sec-Fetch-Site` decides, since it also holds behind a proxy that changes the `Host`. Browsers
    * leave it out on plain HTTP beyond loopback; then the `Origin` must be the `Host`, or a name of
    * `--allowed-host`
    */
  private[server] def isCrossSite(request: Request, allowedHosts: Seq[String]): Boolean =
    request.header("Sec-Fetch-Site") match
      case Some(site) =>
        site != "same-origin" && site != "none"
      case None =>
        request.header("Origin").exists(o => !isOwn(o, request.header("Host"), allowedHosts))

  private def isOwn(origin: String, host: Option[String], allowedHosts: Seq[String]): Boolean =
    // `null` and other origins without an authority are nobody's. Not getHost: it is null for a
    // name with an underscore
    Try(URI(origin))
      .toOption
      .filter(u => u.getScheme != null && u.getRawAuthority != null)
      .exists { uri =>
        val scheme                                        = uri.getScheme.toLowerCase(Locale.ROOT)
        def withoutDefaultPort(authority: String): String =
          val a = authority.toLowerCase(Locale.ROOT)
          scheme match
            case "https" =>
              a.stripSuffix(":443")
            case "http" =>
              a.stripSuffix(":80")
            case _ =>
              a
        host.exists(h => withoutDefaultPort(h) == withoutDefaultPort(uri.getRawAuthority)) ||
        allowedHosts.exists(matches(_, uri.getRawAuthority.replaceFirst(":\\d+$", "")))
      }

  // `*.example.com` allows every name under it, as in uni's check of the Host
  private def matches(allowed: String, name: String): Boolean =
    val a = allowed.toLowerCase(Locale.ROOT)
    val n = name.toLowerCase(Locale.ROOT)
    if a.startsWith("*.") then
      n.endsWith(a.drop(1))
    else
      n == a

end CrossSiteRequests
