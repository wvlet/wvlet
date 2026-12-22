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
import wvlet.uni.cloud.AwsCredentials
import wvlet.uni.cloud.AwsCredentialsProvider

/**
  * Credentials that a catalog gave for one table, fetched again before they expire, so that a scan
  * may run longer than they last. A refresh that returns none fails: other credentials of the
  * process never replace them.
  *
  * @param refresh
  *   asks the catalog for new credentials
  * @param none
  *   the error when the catalog gives none
  */
private[hosted] class VendedCredentials(
    initial: AwsCredentials,
    refresh: () => Option[AwsCredentials],
    none: () => Throwable,
    clock: () => Long
) extends AwsCredentialsProvider:
  import VendedCredentials.*

  private var current   = initial
  private var fetchedAt = clock()
  private var retryAt   = 0L

  override def name: String = "catalog-vended"

  private def refreshAt: Long =
    current.expirationMillis match
      case Some(e) =>
        e - math.min(MarginMillis, math.max(0L, (e - fetchedAt) / 2))
      case None =>
        fetchedAt + UnknownLifetimeMillis

  override def credentials: Option[AwsCredentials] = synchronized {
    val now = clock()
    if now >= refreshAt && (now >= retryAt || isExpired(now)) then
      try
        current = refresh().getOrElse(throw none())
        fetchedAt = clock()
      catch
        // The catalog may answer again before these expire
        case e: Exception
            if current.expirationMillis.isDefined && !isExpired(now) && !isRefusal(e) =>
          retryAt = clock() + RetryMillis
    Some(current)
  }

  private def isExpired(now: Long): Boolean = current.expirationMillis.exists(_ <= now)

  private def isRefusal(e: Exception): Boolean =
    e match
      case w: WvletLangException =>
        Set(StatusCode.PERMISSION_DENIED, StatusCode.UNAUTHENTICATED, StatusCode.TABLE_NOT_FOUND)(
          w.statusCode
        )
      case _ =>
        false

end VendedCredentials

private[hosted] object VendedCredentials:
  /** How long before they expire credentials are fetched again, at most */
  val MarginMillis: Long = 5 * 60 * 1000L

  /** How long to wait after a refresh that failed, while the credentials still work */
  val RetryMillis: Long = 20 * 1000L

  /** How long credentials are used when the catalog doesn't tell when they expire */
  val UnknownLifetimeMillis: Long = 10 * 60 * 1000L
