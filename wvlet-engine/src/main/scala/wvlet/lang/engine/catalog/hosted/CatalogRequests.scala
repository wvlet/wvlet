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
import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.exec.RemoteCall
import wvlet.uni.cloud.CloudErrorCode
import wvlet.uni.cloud.CloudException
import wvlet.uni.cloud.iceberg.IcebergSnapshotConflict
import wvlet.uni.cloud.parquet.ParquetException

/**
  * Sends requests to a catalog service, and turns its errors into those of a query
  *
  * @param kind
  *   what the service is, for messages
  * @param secrets
  *   what no message may quote, should the service send it back
  */
private[engine] class CatalogRequests(val kind: String, secrets: Seq[String] = Nil):

  /** Ask the service, as part of the query: a cancel doesn't wait for it */
  def call[A](what: String)(body: => A): A = explained(what)(RemoteCall.run(body))

  /**
    * Change something in the service. A cancel takes effect before `body`, not during it: nobody
    * would know whether an abandoned commit landed
    */
  def change[A](what: String)(body: => A): A =
    explained(what) {
      QueryToken.check()
      body
    }

  /** `body`, a step of a commit that a cancel no longer stops */
  private[hosted] def explained[A](what: String)(body: => A): A =
    try
      body
    catch
      case e: CloudException =>
        throw errorOf(what, e)
      case _: IcebergSnapshotConflict =>
        throw StatusCode
          .COMMIT_CONFLICT
          .newException(
            s"Failed to ${what}: another command changed the table after this one read it: run this one again"
          )
      case e: (ParquetException | IllegalArgumentException) =>
        throw StatusCode.QUERY_EXECUTION_FAILURE.newException(s"Failed to ${what}: ${shown(e)}")
      case e: WvletLangException =>
        throw e
      case e: InterruptedException =>
        throw e
      case e: Exception =>
        throw StatusCode
          .QUERY_EXECUTION_FAILURE
          .newException(
            s"Failed to ${what}: the ${kind} can't be reached (${e.getClass.getSimpleName})"
          )

  // AWS goes on with the signed request, headers included, after the first line
  private def shown(e: Throwable): String =
    val line = Option(e.getMessage).flatMap(_.linesIterator.nextOption()).getOrElse("")
    MessageSecrets.hide(UrlRedaction.redact(line), secrets).take(500)

  private def errorOf(what: String, e: CloudException): WvletLangException =
    val code =
      e.code match
        case CloudErrorCode.NotFound =>
          StatusCode.TABLE_NOT_FOUND
        case CloudErrorCode.AccessDenied =>
          StatusCode.PERMISSION_DENIED
        case CloudErrorCode.NoCredentials =>
          StatusCode.UNAUTHENTICATED
        case _ =>
          StatusCode.QUERY_EXECUTION_FAILURE
    code.newException(s"Failed to ${what}: ${shown(e)}")

end CatalogRequests
