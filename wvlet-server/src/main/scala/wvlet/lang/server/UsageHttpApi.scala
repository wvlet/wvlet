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
import wvlet.lang.api.v1.query.QueryOutcome
import wvlet.uni.http.HttpStatus
import wvlet.lang.api.StatusCode
import wvlet.uni.http.Request
import wvlet.uni.http.Response
import wvlet.uni.json.JSON.*

import java.time.DateTimeException
import java.time.LocalDate
import java.time.ZoneOffset

/**
  * What users used on each day, over HTTP: org admins see their org, server admins everyone, and
  * other users themselves
  */
class UsageHttpApi(usage: UsageTracker, access: AccessControl) extends JsonHttpApi:
  import JsonHttpApi.*
  import UsageHttpApi.*

  override protected def route(request: Request, principal: Principal): Response =
    if request.path != BasePath then
      errorResponse(
        HttpStatus.NotFound_404,
        StatusCode.INVALID_ARGUMENT,
        s"Unknown path: ${request.path}"
      )
    else
      val body = Body.of(request, Fields)
      val to   = dayOf(body, "to").getOrElse(LocalDate.now(ZoneOffset.UTC))
      val from = dayOf(body, "from").getOrElse(to.minusDays(DefaultDays - 1))
      if from.isAfter(to) || from.isBefore(to.minusDays(MaxDays - 1)) then
        throw invalid(s"The days from ${from} to ${to} must be 1 to ${MaxDays}")
      val rows = usage
        .usage(from, to)
        .collect {
          case (day, owner, total) if canSee(principal, owner) =>
            json(day, owner, total)
        }
      jsonResponse(
        Seq(
          "from"   -> JSONString(from.toString),
          "to"     -> JSONString(to.toString),
          "limits" ->
            JSONObject(
              usage.maxQueryInput.map(n => QueryOutcome.MaxQueryInput -> JSONLong(n)).toSeq ++
                usage.maxOrgInputPerDay.map(n => QueryOutcome.MaxOrgInputPerDay -> JSONLong(n))
            ),
          "usage" -> JSONArray(rows.toIndexedSeq)
        )
      )

  private def canSee(viewer: Principal, owner: UsageOwner): Boolean =
    val me = UsageOwner.of(viewer.user, viewer.org)
    access.isAdmin(viewer) || owner == me ||
    (access.isOrgAdmin(viewer) && owner.org.isDefined && owner.org == me.org)

end UsageHttpApi

object UsageHttpApi:
  val BasePath: String = "/v1/usage"

  /** Days that one request may ask for, which is about how long jobs are kept */
  val MaxDays: Int             = 92
  private val DefaultDays: Int = 7

  private[server] val Fields = Seq("from", "to")

  def handles(path: String): Boolean = path == BasePath || path.startsWith(s"${BasePath}/")

  private def dayOf(body: JsonHttpApi.Body, name: String): Option[LocalDate] = body
    .string(name)
    .map { s =>
      // The time of a day in a year of more digits may not fit a Long
      if !s.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}") then
        throw JsonHttpApi.invalid(s"${name} must be a day such as 2027-01-31")
      try
        LocalDate.parse(s)
      catch
        case _: DateTimeException =>
          throw JsonHttpApi.invalid(s"${name} isn't a day: ${s}")
    }

  private def json(day: LocalDate, owner: UsageOwner, t: UsageTotal): JSONObject = JSONObject(
    Seq("day" -> JSONString(day.toString), "user" -> JSONString(owner.user)) ++
      owner.org.map(o => "org" -> JSONString(o)) ++ Seq("queries" -> JSONLong(t.queries)) ++
      t.inputBytes.known.map(n => "inputBytes" -> JSONLong(n)) ++
      Seq("queriesWithoutInputBytes" -> JSONLong(t.inputBytes.unknown)) ++
      t.cpuNanos.known.map(n => "cpuMillis" -> JSONLong(n / 1000000)) ++
      Seq("queriesWithoutCpuMillis" -> JSONLong(t.cpuNanos.unknown))
  )

end UsageHttpApi
