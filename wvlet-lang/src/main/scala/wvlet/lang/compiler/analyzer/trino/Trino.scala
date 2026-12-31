package wvlet.lang.compiler.analyzer.trino

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.connector.QueryHandle
import wvlet.lang.compiler.connector.QueryResult
import wvlet.lang.compiler.connector.SqlConnector
import wvlet.lang.compiler.query.QueryAudit
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.model.DataType
import wvlet.uni.http.Http
import wvlet.uni.http.HttpMethod
import wvlet.uni.http.HttpSyncClient
import wvlet.uni.http.Request
import wvlet.uni.http.Response
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONBoolean
import wvlet.uni.json.JSON.JSONDouble
import wvlet.uni.json.JSON.JSONLong
import wvlet.uni.json.JSON.JSONNull
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.log.LogSupport
import scala.util.Try

/**
  * Cross-platform Trino client built on uni's `HttpSyncClient`.
  *
  * Drives the Trino [Client Protocol](https://trino.io/docs/current/develop/client-protocol.html):
  *
  *   1. `POST /v1/statement` with the SQL text and `X-Trino-{User,Catalog,Schema,Source}` headers.
  *   2. Read `nextUri` from each response and `GET` it until either `nextUri` is absent (query is
  *      done) or `state` reaches a terminal value (`FINISHED`, `FAILED`, `CANCELED`).
  *   3. Decode the streaming `columns` + `data` payload into a [[QueryResult]] whose rows are the
  *      same `Seq[Option[String]]` shape DuckDB returns, so downstream printers don't need to care
  *      where the rows came from.
  *
  * No JDBC, no platform-specific drivers — pure HTTP, which means the same code runs unchanged on
  * JVM, Node.js (via uni's worker_threads sync HTTP channel), and Scala Native (via the libcurl
  * channel).
  *
  * `submit` returns a [[TrinoQueryHandle]] so callers can poll progress, read live `stats`, and
  * `cancel()` from another thread. `execute` is the synchronous facade for callers that just want
  * the materialized result.
  */
object Trino extends LogSupport:

  /**
    * Submit `sql` to the Trino coordinator described by `config`. Blocks only until the first
    * response (so `queryId` is populated), then returns a handle the caller drives via `await()` or
    * `cancel()`.
    */
  def submit(sql: String, config: TrinoConfig)(using
      progressMonitor: QueryProgressMonitor = QueryProgressMonitor.noOp
  ): TrinoQueryHandle =
    val client = Http.client.withBaseUri(config.baseUri).newSyncClient
    // Captured here: later pages may be read on engine threads
    val audit = QueryAudit.current
    try
      val resp = sendOrThrow(client, withTrinoHeaders(startRequest(sql), config, audit))
      val json = parseBody(resp)
      checkError(json)
      val handle = TrinoQueryHandle(client, config, progressMonitor, audit)
      handle.consume(json)
      handle
    catch
      case e: Throwable =>
        client.close()
        throw e
  end submit

  /**
    * Run `sql` against the Trino coordinator described by `config` and return the materialized
    * result. Blocks until the query reaches a terminal state.
    *
    * Failures from the Trino server (errors in the `error` block, non-2xx responses, empty or
    * non-JSON bodies) are surfaced as `StatusCode.QUERY_EXECUTION_FAILURE` exceptions whose message
    * contains Trino's `errorName`/`message` payload when available.
    */
  def execute(sql: String, config: TrinoConfig)(using
      progressMonitor: QueryProgressMonitor = QueryProgressMonitor.noOp
  ): QueryResult =
    val h = submit(sql, config)
    try h.await()
    finally h.close()

  private[trino] def startRequest(sql: String): Request = Request(
    method = HttpMethod.POST,
    uri = "/v1/statement"
  ).withTextContent(sql)

  /**
    * Re-apply `X-Trino-*` headers on every request. Some gateways (e.g. Treasure Data's Presto
    * front-end) inspect the user header on every request to route to the right backend; omitting it
    * on follow-up GETs / DELETEs fails with `PERMISSION_DENIED`. With `audit`,
    * `X-Trino-Client-Tags` names the Wvlet user and query the statement runs for.
    */
  private[trino] def withTrinoHeaders(
      req: Request,
      config: TrinoConfig,
      audit: Option[QueryAudit] = None
  ): Request =
    val headers = req
      .setHeader("X-Trino-User", config.user)
      .setHeader("X-Trino-Source", config.source)
    val base        = audit.foldLeft(headers)((r, a) => r.setHeader("X-Trino-Client-Tags", a.text))
    val withCatalog = config.catalog.foldLeft(base)((r, c) => r.setHeader("X-Trino-Catalog", c))
    val withSchema = config.schema.foldLeft(withCatalog)((r, s) => r.setHeader("X-Trino-Schema", s))
    authorizationHeader(config).foldLeft(withSchema)((r, v) => r.setHeader("Authorization", v))

  /**
    * A request for the `nextUri` that a response named. Over HTTPS or with a token, it must be on
    * the server that the query was sent to: credentials and rows must not go to another host, or
    * over plain HTTP, because a response says so
    */
  private[trino] def pageRequest(
      method: HttpMethod,
      uri: String,
      config: TrinoConfig,
      audit: Option[QueryAudit]
  ): Request =
    val isGuarded  = config.useHttps || config.token.exists(_.nonEmpty)
    val isRelative = uri.startsWith("/") && !uri.startsWith("//") && !uri.contains('\\')
    if isGuarded && !isRelative then
      val origin = originOf(uri)
      if origin.isEmpty || origin != originOf(config.baseUri) then
        throw StatusCode
          .QUERY_EXECUTION_FAILURE
          .newException(
            s"Trino at ${config.baseUri} continues the query at ${origin.getOrElse(
                "an address that can't be read"
              )}, and Wvlet doesn't send credentials there. If a proxy handles HTTPS for Trino, " +
              "let it pass the Host and X-Forwarded-Proto headers, and set " +
              "http-server.process-forwarded=true in Trino"
          )
    withTrinoHeaders(Request(method = method, uri = uri), config, audit)

  // Refuses user info and backslashes, which can hide the real host
  private val AbsoluteUri =
    """([A-Za-z]+)://(\[[0-9A-Fa-f:.]+\]|[^/?#@:\\\s]+)(?::(\d{1,5}))?(?:[/?#][\s\S]*)?""".r

  /** `scheme://host:port` in lower case, with the default port filled in */
  private def originOf(uri: String): Option[String] =
    uri match
      case AbsoluteUri(scheme, host, port) =>
        val s = scheme.toLowerCase
        Option(port)
          .map(_.toInt)
          .orElse(Map("http" -> 80, "https" -> 443).get(s))
          .map(p => s"${s}://${host.toLowerCase}:${p}")
      case _ =>
        None

  /**
    * The `Authorization` header for the configured credentials: `Bearer <token>` for token auth,
    * `Basic <base64(user:password)>` for password auth. Password credentials require HTTPS — Trino
    * coordinators reject them over insecure connections, so failing here gives a clearer error than
    * the server's would. Setting both is ambiguous and rejected. An empty value counts as unset, as
    * in a profile with `password: ""` for a server without authentication.
    */
  private[trino] def authorizationHeader(config: TrinoConfig): Option[String] =
    (config.token.filter(_.nonEmpty), config.password.filter(_.nonEmpty)) match
      case (Some(_), Some(_)) =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            "Trino auth accepts either a bearer token or a password, not both — unset one"
          )
      case (Some(token), None) =>
        Some(s"Bearer ${token}")
      case (None, Some(password)) =>
        if !config.useHttps then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              "Trino password authentication requires HTTPS — set useHttps on the connection"
            )
        val credential = java
          .util
          .Base64
          .getEncoder
          .encodeToString(s"${config.user}:${password}".getBytes("UTF-8"))
        Some(s"Basic ${credential}")
      case (None, None) =>
        None

  /**
    * Send `req` and surface non-2xx responses as exceptions. `HttpSyncClient` already throws on
    * those codes; the explicit check is belt-and-braces in case retry policy changes upstream.
    */
  private[trino] def sendOrThrow(client: HttpSyncClient, req: Request): Response =
    val resp = client.send(req)
    if !resp.status.isSuccessful then
      throw StatusCode
        .QUERY_EXECUTION_FAILURE
        .newException(
          s"Trino request to ${req.uri} failed: ${resp.status.code} ${resp.status.reason}"
        )
    resp

  private[trino] def parseBody(resp: Response): JSONObject = resp
    .contentAsString
    .map { body =>
      JSON.parse(body) match
        case obj: JSONObject =>
          obj
        case other =>
          throw StatusCode
            .QUERY_EXECUTION_FAILURE
            .newException(s"Unexpected Trino response (not a JSON object): ${other}")
    }
    .getOrElse(
      throw StatusCode.QUERY_EXECUTION_FAILURE.newException("Empty body in Trino response")
    )

  private[trino] def stringField(json: JSONObject, name: String, default: String = "?"): String =
    json
      .get(name)
      .collect { case s: JSONString =>
        s.v
      }
      .getOrElse(default)

  private def statusOf(errorName: String): StatusCode =
    errorName match
      case "EXCEEDED_GLOBAL_MEMORY_LIMIT" | "EXCEEDED_LOCAL_MEMORY_LIMIT" |
          "CLUSTER_OUT_OF_MEMORY" | "EXCEEDED_SPILL_LIMIT" =>
        StatusCode.RESOURCE_EXHAUSTED
      case "EXCEEDED_TIME_LIMIT" | "EXCEEDED_CPU_LIMIT" =>
        StatusCode.OPERATION_TIMED_OUT
      case "USER_CANCELED" | "ADMINISTRATIVELY_KILLED" =>
        StatusCode.QUERY_CANCELLED
      case "CATALOG_NOT_FOUND" =>
        StatusCode.CATALOG_NOT_FOUND
      case _ =>
        StatusCode.QUERY_EXECUTION_FAILURE

  private[trino] def checkError(json: JSONObject): Unit = json
    .get("error")
    .foreach {
      case err: JSONObject =>
        val name = stringField(err, "errorName")
        throw statusOf(name).newException(
          s"Trino query failed (${name}): ${stringField(err, "message")}"
        )
      case _ =>
    }

  /**
    * Coerce a single cell to the same `Option[String]` shape DuckDB returns. Trino sends scalars as
    * JSON primitives and arrays/objects as JSON values; we render the latter via `toJSON` so the
    * CLI printer doesn't crash on structured columns.
    */
  private[trino] def stringifyCell(v: JSONValue): Option[String] =
    v match
      case _: JSONNull =>
        None
      case b: JSONBoolean =>
        Some(b.v.toString)
      case n: JSONLong =>
        Some(n.v.toString)
      case d: JSONDouble =>
        Some(d.v.toString)
      case s: JSONString =>
        Some(s.v)
      case other =>
        Some(other.toJSON)

  /**
    * Map a Trino type string (`bigint`, `varchar(100)`, `timestamp(3) with time zone`, …) to a
    * wvlet `DataType`. We strip trailing parameters before parsing because wvlet's `DataType.parse`
    * doesn't accept the full Trino type grammar — close-enough for column metadata used by the CLI
    * printer. Anything we still can't map (vendor extensions, future Trino additions) falls back to
    * `any` so column display never breaks rendering. Decimal precision/scale and the time zone of
    * timestamps are kept, so local file exports (Parquet) write the source's column types.
    */
  private[trino] def parseTrinoType(name: String): DataType =
    val lower = name.trim.toLowerCase
    val base  = lower.takeWhile(c => c != '(' && c != ' ')
    try
      if base == "timestamp" && lower.endsWith("with time zone") then
        DataType.TimestampType(DataType.TimestampField.TIMESTAMP, withTimeZone = true)
      else if base == "decimal" then
        Try(DataType.parse(lower)).getOrElse(DataType.parse(base))
      else if base == "array" && lower.endsWith(")") then
        DataType.ArrayType(parseTrinoType(lower.drop("array(".length).dropRight(1)))
      else
        DataType.parse(base)
    catch
      case _: Exception =>
        DataType.AnyType

end Trino

/**
  * `SqlConnector` implementation that talks Trino over uni's `HttpSyncClient`. Each `submit` builds
  * its own short-lived `HttpSyncClient` (owned by the returned [[TrinoQueryHandle]]) so the
  * connector instance itself holds no transport state.
  */
class TrinoSqlConnector(val config: TrinoConfig) extends SqlConnector:
  override def submit(sql: String)(using progressMonitor: QueryProgressMonitor): QueryHandle = Trino
    .submit(sql, config)

  override def sendsBase64: Boolean = true

  override def close(): Unit = ()

end TrinoSqlConnector
