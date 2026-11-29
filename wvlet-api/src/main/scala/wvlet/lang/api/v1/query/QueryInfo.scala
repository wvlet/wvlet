package wvlet.lang.api.v1.query

import wvlet.lang.api.SourceLocation
import wvlet.lang.api.StatusCode

import java.time.Instant

/**
  * The state of a submitted query.
  *
  * @param queryId
  *   Server-issued id `yyyyMMdd_HHmmss_<seq>_<server>` (UTC creation time, per-server sequence,
  *   server instance id), e.g. `20261127_155437_00042_x7k2p`
  */
case class QueryInfo(
    queryId: String,
    // For pagination
    pageToken: String,
    status: QueryStatus,
    statusCode: StatusCode,
    queryFragment: Option[String] = None,
    sql: Option[String] = None,
    createdAt: Instant,
    startedAt: Option[Instant] = None,
    completedAt: Option[Instant] = None,
    errors: List[QueryError] = Nil,
    // Partial query result
    result: Option[QueryResult] = None,
    // demo purpose only
    preview: Option[String] = None,
    limit: Option[Int] = None
)

case class QueryResult(
    schema: Seq[Column],
    rows: Seq[Seq[Any]],
    actualTotalRows: Option[Int] = None,
    /** The query stopped early: it has more than `actualTotalRows` rows */
    hasMoreRows: Boolean = false
):
  def totalRows: Int       = actualTotalRows.getOrElse(rows.size)
  def isTruncated: Boolean = hasMoreRows || totalRows > rows.size

case class Column(name: String, typeName: String)

case class QueryError(
    statusCode: StatusCode,
    message: String,
    sourceLocation: SourceLocation,
    stackTrace: Option[Throwable]
)
