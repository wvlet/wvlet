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
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.remote.RemoteLocation

/**
  * How to reach S3 or an S3-compatible store. What is unset comes from the standard AWS environment
  * and profile. Credentials are never set here: they come from the AWS default chain, unless
  * `anonymous` or `credentials` names their provider.
  *
  * @param region
  *   the signing region
  * @param endpoint
  *   the URL of an S3-compatible service
  * @param pathStyle
  *   address objects as `endpoint/bucket/key` instead of `bucket.endpoint/key`
  * @param anonymous
  *   send unsigned requests, for public buckets
  * @param resolved
  *   these are the settings that another process resolved, so an unset endpoint is AWS's, whatever
  *   this process's environment says
  * @param credentials
  *   the id of a credentials provider of this process ([[S3Credentials]]), such as the one of a
  *   table whose catalog vends its keys
  */
case class S3Settings(
    region: Option[String] = None,
    endpoint: Option[String] = None,
    pathStyle: Boolean = false,
    anonymous: Boolean = false,
    resolved: Boolean = false,
    credentials: Option[String] = None
):
  def withRegion(r: String): S3Settings       = copy(region = Some(r))
  def noRegion(): S3Settings                  = copy(region = None)
  def withEndpoint(url: String): S3Settings   = copy(endpoint = Some(url.stripSuffix("/")))
  def noEndpoint(): S3Settings                = copy(endpoint = None)
  def withPathStyle(b: Boolean): S3Settings   = copy(pathStyle = b)
  def withAnonymous(b: Boolean): S3Settings   = copy(anonymous = b)
  def withResolved(b: Boolean): S3Settings    = copy(resolved = b)
  def withCredentials(id: String): S3Settings = copy(credentials = Some(id))
  def noCredentials(): S3Settings             = copy(credentials = None)

object S3Settings:
  val default: S3Settings = S3Settings()

  /** The `s3Region`, `s3Endpoint`, `s3PathStyle`, and `s3Anonymous` properties of connector `c` */
  def of(c: ConnectorConfig): S3Settings =
    def property[A](key: String, expected: String)(parse: String => Option[A]): Option[A] = c
      .properties
      .get(key)
      .map { v =>
        parse(v.toString).getOrElse {
          // An endpoint may hold a password
          val shown =
            if key == "s3Endpoint" then
              ""
            else
              s": ${UrlRedaction.redact(v.toString)}"
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"${key} of connector '${c.name}' must be ${expected}${shown}")
        }
      }
    def flag(key: String): Boolean = property(key, "true or false")(_.toBooleanOption).getOrElse(
      false
    )
    S3Settings(
      property("s3Region", "a region name")(s => Some(s).filter(_.matches("[A-Za-z0-9-]+"))),
      property("s3Endpoint", "an http(s) URL without user info")(s => Some(s).filter(isEndpoint))
        .map(_.stripSuffix("/")),
      pathStyle = flag("s3PathStyle"),
      anonymous = flag("s3Anonymous")
    )

  /** Whether `url` can be an endpoint: http(s)://host[:port][/path], with no user info or query */
  def isEndpoint(url: String): Boolean =
    try
      RemoteLocation.parse(url).isHttp
    catch
      case _: WvletLangException =>
        false

end S3Settings
