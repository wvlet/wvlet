package wvlet.lang.server

import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.WvletLangException
import wvlet.uni.log.LogSupport

/** Logs the errors that requests of the server's APIs end with */
private[server] object ErrorLog extends LogSupport:
  /** The message of `e` for a client or a log line, without the secrets that it quotes */
  def messageOf(e: Throwable): String = UrlRedaction.redact(
    Option(e.getMessage).getOrElse(e.toString)
  )

  /** Logs `e` unless it is a mistake of the caller. `what` names the request */
  def ofServer(what: String, e: Throwable): Unit =
    e match
      case w: WvletLangException if !w.statusCode.isInternalError && !w.statusCode.isBug =>
        ()
      case _ =>
        warnOf(what, e)

  /** Logs `e` with its stack, or without it if that quotes a secret */
  def warnOf(what: String, e: Throwable): Unit =
    val msg = s"${what}: ${messageOf(e)}"
    if UrlRedaction.quotesSecret(e) then
      warn(msg)
    else
      warn(msg, e)

end ErrorLog
