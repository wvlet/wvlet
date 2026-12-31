package wvlet.lang.api.v1.query

import wvlet.uni.util.ULID
import wvlet.lang.api.LinePosition

case class QueryRequest(
    // wvlet query text
    query: String,
    querySelection: QuerySelection = QuerySelection.Single,
    linePosition: LinePosition = LinePosition.NoPosition,
    profile: Option[String] = None,
    schema: Option[String] = None,
    // If true, evaluate test expressions
    isDebugRun: Boolean = true,
    // Limit the max output rows for debug run. A server returns at most 100,000 rows
    maxRows: Option[Int] = None,
    // Identifies the client session so `use` statements (active engine, catalog, schema) affect
    // only this session on the server; requests without a session id share a default session
    sessionId: Option[String] = None,
    // Client-chosen id: resubmitting a request with the same id returns the query it already
    // started instead of running it again (safe retries)
    requestId: ULID = ULID.newULID,
    // `wvlet` (when unset), `sql`, or `auto` (SQL or Wvlet, detected from the text)
    language: Option[String] = None,
    // The server queue to wait in, when its rules allow it; the rules choose one otherwise
    queue: Option[String] = None,
    // Labels the server's queue rules can match: any tag, and the client program's name
    clientTag: Option[String] = None,
    source: Option[String] = None,
    // For a screen that only shows the result: a query that ends in a `group by` returns its keys
    // and any value of each column, instead of the rows of each group
    groupPreview: Boolean = false
):
  def queryLine: String =
    val lines = query.split("\n")
    val line  =
      if linePosition.isEmpty then
        0
      else
        linePosition.line - 1
    if line < lines.length then
      lines(line)
    else
      ""

end QueryRequest
