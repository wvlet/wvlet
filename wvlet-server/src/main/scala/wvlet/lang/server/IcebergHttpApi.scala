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

import wvlet.lang.access.AccessAudit
import wvlet.lang.access.AccessControl
import wvlet.lang.access.Principal
import wvlet.lang.access.Privilege
import wvlet.lang.access.SecurableObject
import wvlet.lang.api.StatusCode
import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.FileCredentials
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.ServedIcebergTable
import wvlet.lang.runner.engine.SharedDatabase
import wvlet.lang.server.auth.Authenticator
import wvlet.uni.http.HttpHeader
import wvlet.uni.http.HttpMethod
import wvlet.uni.http.HttpStatus
import wvlet.uni.http.Request
import wvlet.uni.http.Response
import wvlet.uni.http.RxHttpHandler
import wvlet.uni.json.JSON.*
import wvlet.uni.log.LogSupport
import wvlet.uni.rx.Rx

import java.net.URLDecoder
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.ConcurrentHashMap
import scala.util.control.NonFatal

/**
  * The read part of the Iceberg REST catalog protocol, for the server's shared databases: a
  * warehouse is a database, and a namespace one of its schemas. It has the grants of queries, and
  * what a user may not read is absent. A client reads the files with credentials of its own, or
  * with those of a role that the database has for clients, for the files of one table
  */
class IcebergHttpApi(
    databases: () => Seq[SharedDatabase],
    s3: S3Settings,
    access: AccessControl,
    audit: AccessAudit
) extends RxHttpHandler
    with LogSupport:
  import IcebergHttpApi.*

  // Clients that load a changed table at once wait for one new export of it
  private val exporting = ConcurrentHashMap[String, Object]()

  override def handle(request: Request): Rx[Response] = Rx.single(answer(request))

  private def answer(request: Request): Response =
    request.attribute(Authenticator.identity) match
      case None =>
        unauthenticated
      case Some(user) =>
        try
          val response = route(request, user)
          if request.method == HttpMethod.HEAD then
            JsonHttpApi.noStore(Response(HttpStatus.NoContent_204))
          else
            response
        catch
          case e: Refusal =>
            e.response
          case e: WvletLangException =>
            errorOf(e)
          case NonFatal(e) =>
            warn(s"Iceberg API error on ${request.path}: ${UrlRedaction.redact(e.toString)}", e)
            errorResponse(
              HttpStatus.InternalServerError_500,
              "InternalServerError",
              "The server failed to answer the request"
            )

  private def route(request: Request, user: Principal): Response =
    val segments = request
      .path
      .stripPrefix(s"${BasePath}/")
      .stripSuffix("/")
      .split("/")
      .toList
      .map(decode)
    if request.method != HttpMethod.GET && request.method != HttpMethod.HEAD then
      throw Refusal(
        HttpStatus.NotAcceptable_406,
        "UnsupportedOperationException",
        "This catalog is read-only: write the table with Wvlet"
      )
    access.refresh()
    if !access.isAllowAll && !access.canRunJobs(user) then
      throw Refusal(
        HttpStatus.Forbidden_403,
        "ForbiddenException",
        s"${user} may not read tables: it needs run_job on its org"
      )
    segments match
      case "v1" :: "config" :: Nil =>
        config(request, user)
      case "v1" :: db :: "namespaces" :: Nil =>
        val w     = warehouseOf(db, user)
        val names =
          // Namespaces have no namespaces in them
          if request.getQueryParam("parent").exists(_.nonEmpty) then
            Nil
          else
            w.schemasNow.map(_._1).filter(s => isVisible(user, SecurableObject.schema(db, s)))
        JsonHttpApi.jsonResponse(Seq("namespaces" -> JSONArray(names.map(namespace).toIndexedSeq)))
      case "v1" :: db :: "namespaces" :: ns :: Nil =>
        val (schema, _) = schemaOf(warehouseOf(db, user), db, ns, user)
        JsonHttpApi.jsonResponse(
          Seq("namespace" -> namespace(schema), "properties" -> JSONObject(Nil))
        )
      case "v1" :: db :: "namespaces" :: ns :: "tables" :: Nil =>
        val (schema, tables) = schemaOf(warehouseOf(db, user), db, ns, user)
        val shown = tables.filter(t => mayRead(user, SecurableObject.table(db, schema, t)))
        JsonHttpApi.jsonResponse(
          Seq(
            "identifiers" ->
              JSONArray(
                shown
                  .map(t =>
                    JSONObject(Seq("namespace" -> namespace(schema), "name" -> JSONString(t)))
                  )
                  .toIndexedSeq
              )
          )
        )
      case "v1" :: db :: "namespaces" :: ns :: "tables" :: name :: Nil =>
        val w     = warehouseOf(db, user)
        val table = tableOf(w, db, ns, name, user)
        if request.method == HttpMethod.HEAD then
          JsonHttpApi.jsonResponse(Nil)
        else
          load(databaseOf(db, user), w, table, request, user)
      case _ =>
        throw notFound("NotFoundException", s"Unknown path: ${request.path}")
    end match

  end route

  private def decode(segment: String): String =
    try
      URLDecoder.decode(segment.replace("+", "%2B"), UTF_8)
    catch
      case _: IllegalArgumentException =>
        throw Refusal(
          HttpStatus.BadRequest_400,
          "BadRequestException",
          s"Invalid escape in ${segment}"
        )

  private def config(request: Request, user: Principal): Response =
    val db = request
      .getQueryParam("warehouse")
      .filter(_.nonEmpty)
      .getOrElse(
        throw Refusal(
          HttpStatus.BadRequest_400,
          "BadRequestException",
          "Set the warehouse to the name of a database"
        )
      )
    warehouseOf(db, user)
    JsonHttpApi.jsonResponse(
      Seq(
        "defaults"  -> JSONObject(Nil),
        "overrides" -> JSONObject(Seq("prefix" -> JSONString(db.toLowerCase))),
        // Without the endpoints that write, so that clients refuse a write themselves
        "endpoints" -> JSONArray(Endpoints.map(JSONString(_)).toIndexedSeq)
      )
    )

  private def isVisible(user: Principal, obj: SecurableObject): Boolean =
    access.isAllowAll || access.isVisible(user, obj)

  private def mayRead(user: Principal, table: SecurableObject): Boolean =
    isVisible(user, table) && (access.isAllowAll || access.check(user, table, Privilege.read))

  private def databaseOf(name: String, user: Principal): SharedDatabase =
    val db = name.toLowerCase
    databases()
      .find(d => d.name == db && isVisible(user, SecurableObject.catalog(db)))
      .getOrElse(throw notFound("NoSuchWarehouseException", s"Warehouse not found: ${name}"))

  private def warehouseOf(name: String, user: Principal): LogWarehouse =
    databaseOf(name, user).open match
      case Right(w) =>
        w
      case Left(why) =>
        throw Refusal(
          HttpStatus.ServiceUnavailable_503,
          "ServiceUnavailableException",
          s"Database ${name} can't be opened now: ${why}"
        )

  // A schema with the names of its tables
  private def schemaOf(
      w: LogWarehouse,
      db: String,
      name: String,
      user: Principal
  ): (String, Seq[String]) = w
    .schemasNow
    .find((s, _) => s.equalsIgnoreCase(name) && isVisible(user, SecurableObject.schema(db, s)))
    .getOrElse(throw notFound("NoSuchNamespaceException", s"Namespace not found: ${name}"))

  // The key of a table that the user may read
  private def tableOf(
      w: LogWarehouse,
      db: String,
      ns: String,
      name: String,
      user: Principal
  ): String =
    def missing          = notFound("NoSuchTableException", s"Table not found: ${ns}.${name}")
    val (schema, tables) =
      try
        schemaOf(w, db, ns, user)
      catch
        case _: Refusal =>
          throw missing
    val table = tables.find(_.equalsIgnoreCase(name)).getOrElse(throw missing)
    val obj   = SecurableObject.table(db, schema, table)
    val isOk  = mayRead(user, obj)
    audit.decided(user, obj, Privilege.read, isOk)
    if !isOk then
      throw missing
    s"${db.toLowerCase}.${schema}.${table}"

  // What a client needs to read the files of the table, or why it gets nothing
  private def credentialsOf(
      db: SharedDatabase,
      w: LogWarehouse,
      table: ServedIcebergTable,
      user: Principal
  ): Either[Seq[(String, String)], Seq[(String, String)]] = FileCredentials
    .readOnly(db.clientRole, user, table.files, s3, Option.when(db.namesWrites)(w.writePrefixes))
    .left
    .map(why => Seq(NoCredentials -> s"No credentials for these files: ${why}"))
    .map { c =>
      val at = FileCredentials.settingsFor(table.location, s3)
      Seq("s3.access-key-id" -> c.accessKeyId, "s3.secret-access-key" -> c.secretAccessKey) ++
        c.sessionToken.map("s3.session-token" -> _) ++
        c.expirationMillis.map(t => "s3.session-token-expires-at-ms" -> t.toString) ++
        at.region.toSeq.flatMap(r => Seq("s3.region" -> r, "client.region" -> r)) ++
        at.endpoint.map("s3.endpoint" -> _) ++
        Option.when(at.pathStyle)("s3.path-style-access" -> "true")
    }

  private def load(
      db: SharedDatabase,
      w: LogWarehouse,
      key: String,
      request: Request,
      user: Principal
  ): Response =
    val t = exporting
      .computeIfAbsent(key.toLowerCase, _ => Object())
      .synchronized(w.serveIceberg(key))
    val config =
      if asksForCredentials(request) then
        credentialsOf(db, w, t, user)
      else
        Right(Nil)
    val properties = JSONObject(config.merge.map((k, v) => k -> JSONString(v)))
    JsonHttpApi.jsonResponse(
      Seq(
        "metadata-location" -> JSONString(t.location),
        "metadata"          -> t.metadata,
        "config"            -> properties
      ) ++
        // DuckDB uses those of `config` only under the table's folder, which has no data files
        Option.when(config.exists(_.nonEmpty))(
          "storage-credentials" ->
            JSONArray(
              IndexedSeq(
                JSONObject(Seq("prefix" -> JSONString(s"${db.root}/"), "config" -> properties))
              )
            )
        )
    )

  end load

end IcebergHttpApi

object IcebergHttpApi:
  val BasePath: String = "/iceberg"

  def handles(path: String): Boolean = path == BasePath || path.startsWith(s"${BasePath}/")

  /** The property of a table that says why a client that asked for credentials got none */
  val NoCredentials: String = "wvlet.no-vended-credentials"

  private def asksForCredentials(request: Request): Boolean = request
    .header("X-Iceberg-Access-Delegation")
    .exists(_.split(',').exists(_.trim.equalsIgnoreCase("vended-credentials")))

  private val Endpoints = Seq(
    "GET /v1/{prefix}/namespaces",
    "GET /v1/{prefix}/namespaces/{namespace}",
    "HEAD /v1/{prefix}/namespaces/{namespace}",
    "GET /v1/{prefix}/namespaces/{namespace}/tables",
    "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}"
  )

  private class Refusal(val status: HttpStatus, val kind: String, message: String)
      extends RuntimeException(message, null, false, false):
    def response: Response = errorResponse(status, kind, message)

  private def notFound(kind: String, message: String): Refusal = Refusal(
    HttpStatus.NotFound_404,
    kind,
    message
  )

  private def namespace(schema: String): JSONArray = JSONArray(IndexedSeq(JSONString(schema)))

  /** An error as the protocol has it */
  private def errorResponse(status: HttpStatus, kind: String, message: String): Response =
    JsonHttpApi.noStore(
      Response(status).withJsonContent(
        JSONObject(
          Seq(
            "error" ->
              JSONObject(
                Seq(
                  "message" -> JSONString(message),
                  "type"    -> JSONString(kind),
                  "code"    -> JSONLong(status.code)
                )
              )
          )
        ).toJSON
      )
    )

  private def errorOf(e: WvletLangException): Response =
    val message = UrlRedaction.redact(e.getMessage)
    e.statusCode match
      case StatusCode.TABLE_NOT_FOUND =>
        errorResponse(HttpStatus.NotFound_404, "NoSuchTableException", message)
      case StatusCode.NOT_IMPLEMENTED =>
        errorResponse(HttpStatus.NotAcceptable_406, "UnsupportedOperationException", message)
      // Clients try again on this status
      case StatusCode.COMMIT_CONFLICT =>
        errorResponse(HttpStatus.ServiceUnavailable_503, "ServiceUnavailableException", message)
      case c =>
        errorResponse(JsonHttpApi.httpStatusOf(c), c.name, message)

  private def unauthenticated: Response = errorResponse(
    HttpStatus.Unauthorized_401,
    "NotAuthorizedException",
    "Missing or invalid bearer token"
  )

  /** Gives the refusals of the layers around the API, such as a missing token, its shape */
  def withErrorShape(handler: RxHttpHandler): RxHttpHandler =
    request =>
      if !handles(request.path) then
        handler.handle(request)
      else
        handler
          .handle(request)
          .map { r =>
            if r.status == HttpStatus.Unauthorized_401 then
              r.header(HttpHeader.WWWAuthenticate)
                .fold(unauthenticated)(unauthenticated.setHeader(HttpHeader.WWWAuthenticate, _))
            else if r.status == HttpStatus.Forbidden_403 then
              JsonHttpApi
                .messageOf(r)
                .fold(r)(m => errorResponse(HttpStatus.Forbidden_403, "ForbiddenException", m))
            else
              r
          }

end IcebergHttpApi
