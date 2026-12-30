package wvlet.lang.server

import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters.*

/**
  * STS and the policies of IAM for [[FakeS3Server]]: the role `role` may read everything, and each
  * session of it only what its session policy allows. The key of the server itself
  * ([[FakeIam.ServerKey]]) may assume the role, and use only the buckets `serverBuckets`
  */
class FakeIam(
    val role: String,
    externalId: Option[String] = None,
    lifeSeconds: Long = 3600,
    serverIsAnonymous: Boolean = false,
    serverBuckets: Set[String] = Set.empty
):
  import FakeIam.*

  private val sessions = ConcurrentHashMap[String, Session]()
  private val count    = AtomicInteger()

  /** What each request asked for, in order */
  val requests = ConcurrentLinkedQueue[Asked]()

  /** Every session handed out, in order */
  val assumed = ConcurrentLinkedQueue[Session]()

  /** A session of the role, or None when the caller may not have one */
  def assume(form: Map[String, String], signedWith: String): Option[Session] =
    Option.when(
      signedWith == ServerKey && form.get("RoleArn").contains(role) &&
        form.get("ExternalId") == externalId
    ) {
      val n    = count.incrementAndGet()
      val tags =
        Iterator
          .from(1)
          .map(i => form.get(s"Tags.member.${i}.Key") -> form.get(s"Tags.member.${i}.Value"))
          .takeWhile(_._1.isDefined)
          .map((k, v) => k.get -> v.getOrElse(""))
          .toMap
      val s = Session(
        s"ASIASESSION${n}",
        s"session-secret-${n}",
        s"session-token-${n}",
        form("RoleSessionName"),
        tags,
        form.get("Policy"),
        java.time.Instant.now().plusSeconds(lifeSeconds)
      )
      sessions.put(s.key, s)
      assumed.add(s)
      s
    }

  /** Whether the key may do `action` on `resource`, with the keys of the request for conditions */
  def allows(
      key: String,
      token: Option[String],
      action: String,
      resource: String,
      conditions: Map[String, String]
  ): Boolean =
    val session = Option(sessions.get(key)).filter(s => token.contains(s.token))
    val allowed =
      (serverIsAnonymous && key.isEmpty) || (
        key == ServerKey && serverBuckets(resource.stripPrefix("arn:aws:s3:::").takeWhile(_ != '/'))
      ) ||
        session.exists(
          _.policy
            .forall { text =>
              val statements =
                fieldsOf(JSON.parse(text))("Statement") match
                  case JSONArray(ss) =>
                    ss.map(fieldsOf)
                  case s =>
                    Seq(fieldsOf(s))
              val matching = statements.filter { s =>
                textsOf(s("Action")).exists(like(_, action)) &&
                textsOf(s("Resource")).exists(like(_, resource)) &&
                s.get("Condition")
                  .forall(c =>
                    fieldsOf(fieldsOf(c)("StringLike")).forall((k, pattern) =>
                      // A key that the request doesn't have never matches
                      conditions.get(k).exists(like(textOf(pattern), _))
                    )
                  )
              }
              matching.nonEmpty && matching.forall(s => textOf(s("Effect")) == "Allow")
            }
        )
    requests.add(Asked(session.fold(key)(_.name), action, resource, allowed))
    allowed

  end allows

end FakeIam

object FakeIam:
  val ServerKey: String = "TESTKEY"

  case class Session(
      key: String,
      secret: String,
      token: String,
      name: String,
      tags: Map[String, String],
      policy: Option[String],
      expiration: java.time.Instant
  )

  case class Asked(who: String, action: String, resource: String, allowed: Boolean)

  private def fieldsOf(v: JSONValue): Map[String, JSONValue] =
    v match
      case JSONObject(fs) =>
        fs.toMap
      case other =>
        throw IllegalArgumentException(s"Not an object: ${other}")

  private def textsOf(v: JSONValue): Seq[String] =
    v match
      case JSONArray(vs) =>
        vs.map(textOf)
      case one =>
        Seq(textOf(one))

  private def textOf(v: JSONValue): String =
    v match
      case JSONString(s) =>
        s
      case other =>
        throw IllegalArgumentException(s"Not a text: ${other}")

  // `*` and `?` match, and `${$}` is a dollar sign
  private def like(pattern: String, text: String): Boolean =
    val regex =
      pattern
        .split("(?=[*?])|(?<=[*?])")
        .map {
          case "*" =>
            ".*"
          case "?" =>
            "."
          case s =>
            java.util.regex.Pattern.quote(s.replace("${$}", "$"))
        }
        .mkString
    java.util.regex.Pattern.compile(regex, java.util.regex.Pattern.DOTALL).matcher(text).matches

end FakeIam
