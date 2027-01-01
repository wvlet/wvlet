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
package wvlet.lang.api.v1.query

/**
  * The body of `POST /v1/statement`, the native query protocol's submit request.
  *
  * @param query
  *   the query text
  * @param language
  *   `auto` (SQL or Wvlet, detected), `sql`, or `wvlet` (the default)
  * @param sessionId
  *   the client's session, so `use` statements persist across its queries
  * @param profile
  *   the server-side profile to run under (admins only)
  * @param requestId
  *   a client-chosen id: resubmitting it returns the query it started
  * @param waitMillis
  *   how long the submit waits for the first batch before answering without one
  * @param queue
  *   the server queue to wait in, when its rules allow it; the rules choose one otherwise
  * @param clientTag
  *   any label, which the server's queue rules can match
  * @param source
  *   the client program's name, which the server's queue rules can match
  */
case class StatementRequest(
    query: String,
    language: Option[String] = None,
    sessionId: Option[String] = None,
    profile: Option[String] = None,
    requestId: Option[String] = None,
    waitMillis: Option[Long] = None,
    queue: Option[String] = None,
    clientTag: Option[String] = None,
    source: Option[String] = None
)

/** The JSON body of an error answer: the status code name and the message */
case class StatementError(code: String, message: String)

/**
  * Paths, headers, and statuses of the native query protocol: a query is submitted with `POST
  * /v1/statement`, which answers with its first result batch when one is ready within the wait. The
  * remaining batches are fetched by index, in parallel if the client likes, at [[batchPath]]. Each
  * batch body is a self-contained Arrow IPC stream (the schema, one or more record batches, the
  * end-of-stream marker).
  *
  * Every request is a POST, so the server's bearer-token check covers all of them. Paths after the
  * submit carry the query's slug, a random secret returned only to the submitter.
  */
object StatementProtocol:
  val BasePath: String = "/v1/statement"

  /** The media type of a batch body */
  val ArrowStreamMediaType: String = "application/vnd.apache.arrow.stream"

  val QueryIdHeader: String = "X-Wvlet-Query-Id"
  val SlugHeader: String    = "X-Wvlet-Slug"

  /** QUEUED, RUNNING, FINISHED, FAILED, or CANCELED */
  val StatusHeader: String = "X-Wvlet-Query-Status"

  /** The index of the batch in the body */
  val BatchHeader: String = "X-Wvlet-Batch"

  /** The number of batches of the result, once the query finished */
  val BatchCountHeader: String = "X-Wvlet-Batch-Count"

  /** The number of rows of the result, once the query finished */
  val RowCountHeader: String = "X-Wvlet-Row-Count"

  /** The number of rows in the body's batch */
  val BatchRowsHeader: String = "X-Wvlet-Batch-Rows"

  /** The CRC32C of the body, as an unsigned decimal number */
  val Crc32cHeader: String = "X-Wvlet-Crc32c"

  /** `true` when the result stopped at the server's row cap of queries on other engines */
  val TruncatedHeader: String = "X-Wvlet-Truncated"

  /** The status code name of a failed query or request (e.g. `SYNTAX_ERROR`) */
  val ErrorCodeHeader: String = "X-Wvlet-Error-Code"

  /** The wait of a batch fetch, in milliseconds, as a query parameter */
  val WaitParam: String = "wait"

  /** The Arrow field metadata key holding a column's Wvlet type name, e.g. `decimal(15,2)` */
  val WvletTypeMetadataKey: String = "wvlet.type"

  def batchPath(queryId: String, slug: String, index: Int): String =
    s"${BasePath}/${queryId}/${slug}/batch/${index}"

  def cancelPath(queryId: String, slug: String): String = s"${BasePath}/${queryId}/${slug}/cancel"

  def closePath(queryId: String, slug: String): String = s"${BasePath}/${queryId}/${slug}/close"

end StatementProtocol
