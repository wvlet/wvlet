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

import wvlet.lang.access.AccessControl
import wvlet.lang.access.Principal
import wvlet.lang.api.StatusCode
import wvlet.lang.server.auth.ApiTokens
import wvlet.lang.server.auth.TokenRecord
import wvlet.uni.http.HttpHeader
import wvlet.uni.http.HttpStatus
import wvlet.uni.http.Request
import wvlet.uni.http.Response
import wvlet.uni.json.JSON.*

import java.time.Instant
import scala.concurrent.duration.*

/**
  * The HTTP API of [[ApiTokens]]: users make, list, and revoke their own tokens, and org admins
  * also those of their org, with the tokens of its service accounts.
  *
  * @param tokens
  *   None on a server without users
  */
class TokenHttpApi(tokens: Option[ApiTokens], access: AccessControl) extends JsonHttpApi:
  import JsonHttpApi.*
  import TokenHttpApi.*

  override protected def route(request: Request, principal: Principal): Response =
    val t = tokens.getOrElse(throw invalid("This server has no users, so it has no API tokens"))
    request.path.stripPrefix(BasePath).split("/").filter(_.nonEmpty).toList match
      case Nil =>
        create(t, Body.of(request, CreateFields), request, principal)
      case List("list") =>
        Body.of(request, Nil)
        jsonResponse(
          Seq("tokens" -> JSONArray(t.list(canSee(principal, _)).map(json).toIndexedSeq))
        )
      case List(id, "revoke") =>
        Body.of(request, Nil)
        val revoked = t
          .revoke(principal, id, canSee(principal, _))
          .getOrElse(throw StatusCode.TOKEN_NOT_FOUND.newException(s"Token not found: ${id}"))
        jsonResponse(json(revoked).v)
      case _ =>
        errorResponse(
          HttpStatus.NotFound_404,
          StatusCode.INVALID_ARGUMENT,
          s"Unknown path: ${request.path}"
        )

  private def create(
      tokens: ApiTokens,
      body: Body,
      request: Request,
      principal: Principal
  ): Response =
    val service = body.string("service")
    val org     = body.string("org").orElse(principal.org)
    if service.isEmpty && body.string("org").isDefined then
      throw invalid("org is only for a service account")
    val mayMake =
      service.isEmpty || access.isAdmin(principal) ||
        (access.isOrgAdmin(principal) && org == principal.org)
    if !mayMake then
      throw StatusCode
        .PERMISSION_DENIED
        .newException("Only an admin of the org may make tokens of its service accounts")
    // The policy can name a service account as a server admin, which an org's admin isn't
    val isAdminAccount = service.exists(s =>
      access.isAdmin(Principal(ApiTokens.serviceUserOf(s, org), org = org))
    )
    if isAdminAccount && !access.isAdmin(principal) then
      throw StatusCode
        .PERMISSION_DENIED
        .newException("This service account is a server admin, so only a server admin may do this")
    val credential = bearerOf(request)
      .flatMap(tokens.credentialOf)
      .getOrElse(
        throw StatusCode
          .PERMISSION_DENIED
          .newException("The server can't tell what kind of token this request has")
      )
    val maxDays         = tokens.maxLifetime.toDays
    val (token, record) = tokens.create(
      principal,
      credential,
      body.string("name").getOrElse(throw invalid("The request needs a name")),
      body
        .long("expiresInDays", 1, maxDays)
        .getOrElse(ApiTokens.DefaultLifetime.toDays.min(maxDays))
        .days,
      service,
      org
    )
    jsonResponse(json(record).v :+ "token" -> JSONString(token))

  end create

  private def canSee(viewer: Principal, t: TokenRecord): Boolean =
    access.isAdmin(viewer) ||
      (t.user == viewer.user && t.org == viewer.org) || (
        access.isOrgAdmin(viewer) && t.org.isDefined && t.org == viewer.org &&
          !access.isAdmin(Principal(t.user, org = t.org))
      )

  private def json(t: TokenRecord): JSONObject =
    def time(millis: Long) = JSONString(Instant.ofEpochMilli(millis).toString)
    JSONObject(
      Seq("id" -> JSONString(t.id), "name" -> JSONString(t.name), "user" -> JSONString(t.user)) ++
        t.org.map(o => "org" -> JSONString(o)) ++
        Seq(
          "createdBy" -> JSONString(t.createdBy),
          "createdAt" -> time(t.createdAtMillis),
          "expiresAt" -> time(t.expiresAtMillis)
        ) ++ t.lastUsedAtMillis.map(m => "lastUsedAt" -> time(m)) ++
        t.revokedAtMillis.map(m => "revokedAt" -> time(m)) ++
        t.revokedBy.map(u => "revokedBy" -> JSONString(u))
    )

end TokenHttpApi

object TokenHttpApi:
  val BasePath: String = "/v1/tokens"

  private[server] val CreateFields = Seq("name", "expiresInDays", "service", "org")

  def handles(path: String): Boolean = path == BasePath || path.startsWith(s"${BasePath}/")

  private def bearerOf(request: Request): Option[String] =
    request.headerValues(HttpHeader.Authorization) match
      // The scheme has no case
      case Seq(s"${scheme} ${token}") if scheme.equalsIgnoreCase("Bearer") =>
        Some(token.trim)
      case _ =>
        None

end TokenHttpApi
