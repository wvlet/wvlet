package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.Profile
import wvlet.uni.http.HttpErrorCode
import wvlet.uni.http.HttpException

/**
  * The server that a command talks to, when it isn't always named by an option.
  *
  * @param reason
  *   Why it is this server, for the message that names it
  * @param token
  *   The bearer token that belongs to the choice. Without one, the saved sign-in of the URL is used
  * @param withholdsToken
  *   Whether `WVLET_SERVER_TOKEN` is set but not sent, since the user didn't name this server
  */
private[cli] case class ServerChoice(
    url: String,
    reason: String,
    token: Option[String] = None,
    withholdsToken: Boolean = false
):
  /** Names the server, for the commands whose option doesn't */
  def describe: String =
    val note =
      if withholdsToken then
        s". ${ServerChoice.TokenEnv} is sent only to a server of --server or ${ServerChoice.UrlEnv}"
      else
        ""
    s"Using the server ${url} (${reason})${note}"

  /** Run `body`, which calls the server. When the connection fails, the error says how to go on */
  def reach[A](body: => A): A =
    try
      body
    catch
      case ServerChoice.ConnectionFailure(cause) =>
        val message = Option(cause.getMessage).getOrElse(cause.toString)
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Could not reach the wvlet server at ${url} (${reason}): ${message}. If none runs " +
              "there, start one with `wvlet server start`. To use another, give --server <url>, " +
              s"-p <profile>, or ${ServerChoice.UrlEnv}",
            cause
          )

end ServerChoice

private[cli] object ServerChoice:
  /** The environment variable holding the bearer token of a server that the user names */
  val TokenEnv: String = "WVLET_SERVER_TOKEN"

  /** The environment variable naming the server */
  val UrlEnv: String = "WVLET_SERVER_URL"

  /** Where `wvlet server start` listens by default */
  val LocalUrl: String = "http://localhost:9090"

  /**
    * The server of the command: `--server`, the profile of `-p`, `WVLET_SERVER_URL`, the one of the
    * last sign-in, or the one on this computer. `WVLET_SERVER_TOKEN` goes only to a server whose
    * URL the user gave, so that it never reaches one that Wvlet picked
    */
  def choose(
      server: Option[String],
      profile: Option[String],
      env: String => Option[String],
      lastSignIn: => Option[String],
      profileOf: String => Profile = Profile.requireProfile(_)
  ): ServerChoice =
    def named(url: String, reason: String) = ServerChoice(
      url.stripSuffix("/"),
      reason,
      env(TokenEnv)
    )
    def found(url: String, reason: String) = ServerChoice(
      url,
      reason,
      withholdsToken = env(TokenEnv).isDefined
    )
    server
      .map(named(_, "from --server"))
      .orElse(profile.map(name => ofProfile(name, profileOf(name))))
      .orElse(env(UrlEnv).map(named(_, s"from ${UrlEnv}")))
      .orElse(lastSignIn.map(found(_, "of your last wvlet server login")))
      .getOrElse(found(LocalUrl, "the default"))

  private def ofProfile(name: String, profile: Profile): ServerChoice =
    val engine = profile.defaultEngine
    if !(engine.`type`.equalsIgnoreCase("wvlet") && engine.host.isDefined) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"The connector of profile '${name}' isn't a wvlet server (type wvlet, with a host)"
        )
    ServerChoice(
      WvletCliCommands.serverBaseUri(engine),
      s"from profile ${name}",
      engine.properties.get("token").map(_.toString)
    )

  /** The first failure to connect, or to keep the connection, in the causes of an exception */
  private object ConnectionFailure:
    def unapply(e: Throwable): Option[Throwable] = Iterator
      .iterate(e)(_.getCause)
      .take(10)
      .takeWhile(_ != null)
      .find {
        case h: HttpException =>
          h.status.isEmpty && (
            h.errorCode == HttpErrorCode.ConnectionFailed ||
              h.errorCode == HttpErrorCode.ConnectionTimeout
          )
        case other =>
          other.getClass.getName == "java.net.ConnectException"
      }

end ServerChoice
