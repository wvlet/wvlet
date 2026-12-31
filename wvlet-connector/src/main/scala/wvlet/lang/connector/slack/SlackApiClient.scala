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
package wvlet.lang.connector.slack

import wvlet.lang.api.StatusCode
import wvlet.uni.control.ResultClass
import wvlet.uni.control.Retry
import wvlet.uni.http.ContentType
import wvlet.uni.http.Http
import wvlet.uni.http.HttpException
import wvlet.uni.http.HttpSyncClient
import wvlet.uni.http.Request
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONBoolean
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.log.LogSupport

case class SlackChannel(
    id: String,
    name: String,
    isPrivate: Boolean,
    numMembers: Long,
    topic: String
)

case class SlackUser(id: String, name: String, realName: String, isBot: Boolean)

case class SlackMessage(
    channel: String,
    user: String,
    text: String,
    ts: String,
    threadTs: Option[String]
)

/** The error name of an `ok: false` answer of Slack, the cause of the reported error */
case class SlackApiError(name: String) extends Exception(name)

/**
  * The subset of the Slack Web API the connector consumes. Injectable so tests can run against an
  * in-memory workspace instead of HTTP
  */
trait SlackApiClient:
  def listChannels(): List[SlackChannel]
  def listUsers(): List[SlackUser]

  /** Latest messages of a channel, newest first, up to `limit` */
  def channelHistory(channelId: String, limit: Int): List[SlackMessage]

  def postMessage(channel: String, text: String): Unit

/**
  * Slack Web API client over uni's HTTP client. Handles cursor-based pagination for the list
  * endpoints and surfaces Slack's `ok: false` responses as errors
  */
class HttpSlackApiClient(token: String, baseUrl: String = "https://slack.com/api")
    extends SlackApiClient
    with LogSupport:

  private lazy val client: HttpSyncClient = Http.client.withBaseUri(baseUrl).newSyncClient

  private def call(
      method: String,
      params: Map[String, String],
      client: HttpSyncClient = client
  ): JSONObject =
    val form = params
      .map { case (k, v) =>
        s"${k}=${java.net.URLEncoder.encode(v, "UTF-8")}"
      }
      .mkString("&")
    val request = Request
      .post(s"/${method}")
      .withTextContent(form)
      .withContentType(ContentType.ApplicationFormUrlEncoded)
      .setHeader("Authorization", s"Bearer ${token}")
    val response = client.send(request)
    val body     = response.contentAsString.getOrElse("{}")
    JSON.parse(body) match
      case o: JSONObject if o.get("ok").contains(JSONBoolean(true)) =>
        o
      case o: JSONObject =>
        val error = o
          .get("error")
          .collect { case JSONString(s) =>
            s
          }
          .getOrElse("unknown error")
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Slack API ${method} failed: ${error}", SlackApiError(error))
      case other =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Slack API ${method} returned unexpected response")

  end call

  // Iterate a cursor-paginated list endpoint, collecting `field` arrays until the cursor runs
  // out, `maxItems` rows are collected, or the page cap is hit (a repeated or never-ending
  // cursor from a misbehaving endpoint must not spin forever)
  private def paginate(
      method: String,
      params: Map[String, String],
      field: String,
      maxItems: Int = Int.MaxValue
  ): List[JSONObject] =
    val results   = List.newBuilder[JSONObject]
    var collected = 0
    var cursor    = ""
    var pages     = 0
    var more      = true
    while more && collected < maxItems && pages < HttpSlackApiClient.MaxPages do
      val pageParams =
        if cursor.isEmpty then
          params
        else
          params + ("cursor" -> cursor)
      val page = call(method, pageParams)
      pages += 1
      page.get(field) match
        case Some(JSONArray(items)) =>
          items.foreach {
            case o: JSONObject =>
              results += o
              collected += 1
            case _ =>
          }
        case _ =>
      val nextCursor = page
        .get("response_metadata")
        .collect { case m: JSONObject =>
          m
        }
        .flatMap(_.get("next_cursor"))
        .collect { case JSONString(s) =>
          s
        }
        .getOrElse("")
      more = nextCursor.nonEmpty && nextCursor != cursor
      cursor = nextCursor
    if more && collected < maxItems then
      warn(s"Slack API ${method} has more than ${pages} pages: the rest is left out")
    results.result()

  end paginate

  private def str(o: JSONObject, key: String): String = o
    .get(key)
    .collect { case JSONString(s) =>
      s
    }
    .getOrElse("")

  private def bool(o: JSONObject, key: String): Boolean = o.get(key).contains(JSONBoolean(true))

  override def listChannels(): List[SlackChannel] = paginate(
    "conversations.list",
    Map("limit" -> "200", "types" -> "public_channel,private_channel"),
    "channels"
  ).map { c =>
    SlackChannel(
      id = str(c, "id"),
      name = str(c, "name"),
      isPrivate = bool(c, "is_private"),
      numMembers = c
        .get("num_members")
        .collect {
          case n: JSON.JSONLong =>
            n.v
          case n: JSON.JSONDouble =>
            n.v.toLong
        }
        .getOrElse(0L),
      topic = c
        .get("topic")
        .collect { case t: JSONObject =>
          str(t, "value")
        }
        .getOrElse("")
    )
  }

  override def listUsers(): List[SlackUser] = paginate(
    "users.list",
    Map("limit" -> "200"),
    "members"
  ).map { u =>
    SlackUser(
      id = str(u, "id"),
      name = str(u, "name"),
      realName = u
        .get("profile")
        .collect { case p: JSONObject =>
          str(p, "real_name")
        }
        .getOrElse(""),
      isBot = bool(u, "is_bot")
    )
  }

  override def channelHistory(channelId: String, limit: Int): List[SlackMessage] = paginate(
    "conversations.history",
    Map("channel" -> channelId, "limit" -> limit.min(200).toString),
    "messages",
    maxItems = limit
  ).take(limit)
    .map { m =>
      SlackMessage(
        channel = channelId,
        user = str(m, "user"),
        text = str(m, "text"),
        ts = str(m, "ts"),
        threadTs = m
          .get("thread_ts")
          .collect { case JSONString(s) =>
            s
          }
      )
    }

  // Slack may have posted the message although the request failed, unless it refused it for the
  // rate limit
  override def postMessage(channel: String, text: String): Unit = Retry
    .withJitter()
    .withErrorClassifier { e =>
      if HttpSlackApiClient.isRateLimited(e) then
        ResultClass.retryableFailure(e)
      else
        ResultClass.nonRetryableFailure(e)
    }
    .run {
      call("chat.postMessage", Map("channel" -> channel, "text" -> text), client.noRetry)
    }

end HttpSlackApiClient

object HttpSlackApiClient:
  /** Hard cap on pages per paginated call, guarding against never-ending cursors */
  val MaxPages = 1000

  private def isRateLimited(e: Throwable): Boolean = Iterator
    .iterate(e)(_.getCause)
    .takeWhile(_ != null)
    .take(8)
    .exists {
      case h: HttpException =>
        h.statusCode.contains(429)
      case _ =>
        false
    }
