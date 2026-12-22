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
package wvlet.lang.engine.catalog.hosted

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.engine.catalog.S3Settings
import wvlet.uni.cloud.AwsCredentialsProvider
import wvlet.uni.cloud.CloudException

/**
  * The properties of a catalog connector. A property that isn't `known` is an error, so that a
  * misspelled one doesn't silently read with other credentials. No error quotes a value
  */
private[hosted] class CatalogProperties(c: ConnectorConfig, known: Set[String]):
  c.properties
    .keys
    .toSeq
    .sorted
    .find(k => !known.contains(k))
    .foreach { k =>
      throw invalid(s"unknown property ${k} (known: ${known.toSeq.sorted.mkString(", ")})")
    }

  def invalid(why: String): WvletLangException = StatusCode
    .INVALID_ARGUMENT
    .newException(s"Connector '${c.name}' of type ${c.`type`}: ${why}")

  def string(key: String): Option[String] = c
    .properties
    .get(key)
    .map(_.toString.trim)
    .filter(_.nonEmpty)

  def required(key: String): String = string(key).getOrElse(throw invalid(s"set ${key}"))

  /** The value of `key`, one of `values`, the first when unset */
  def oneOf(key: String, values: String*): String =
    val v = string(key).map(_.toLowerCase).getOrElse(values.head)
    if !values.contains(v) then
      throw invalid(s"${key} must be one of ${values.mkString(", ")}")
    v

  /** Reject `keys`, which mean something only when `key` is `value` */
  def onlyWith(key: String, actual: String, value: String, keys: String*): Unit =
    if actual != value then
      keys.find(string(_).isDefined).foreach(k => throw invalid(s"${k} needs ${key}: ${value}"))

  /** The values that no message may quote */
  def secrets: Seq[String] = Seq("token", "clientSecret").flatMap(string)

  def uri: String =
    val u = required("uri")
    if !S3Settings.isEndpoint(u) then
      throw invalid("uri must be an http(s) URL without user info or a query string")
    u

  private def boolean(key: String): Boolean = string(key).exists(v =>
    v.toBooleanOption.getOrElse(throw invalid(s"${key} must be true or false"))
  )

  def s3Settings: S3Settings =
    val endpoint = string("s3Endpoint")
    if endpoint.exists(!S3Settings.isEndpoint(_)) then
      throw invalid("s3Endpoint must be an http(s) URL without user info")
    S3Settings(
      region = string("s3Region"),
      endpoint = endpoint.map(_.stripSuffix("/")),
      pathStyle = boolean("s3PathStyle"),
      anonymous = boolean("s3Anonymous")
    )

  /** The AWS default chain or the profile `awsProfile`, which assumes `roleArn` when it is set */
  def awsCredentials: AwsCredentialsProvider =
    val source =
      string("awsProfile").fold(AwsCredentialsProvider.default)(AwsCredentialsProvider.profile(_))
    string("roleArn") match
      case Some(role) =>
        AwsCredentialsProvider.assumeRole(
          source,
          role,
          externalId = string("externalId"),
          region = string("region")
        )
      case None if string("externalId").isDefined =>
        throw invalid("externalId needs roleArn")
      case None =>
        source

  /** `body`, with uni's complaints about settings as errors of this connector */
  def guarded[A](body: => A): A =
    try
      body
    catch
      case e: CloudException =>
        throw invalid(e.getMessage)

end CatalogProperties
