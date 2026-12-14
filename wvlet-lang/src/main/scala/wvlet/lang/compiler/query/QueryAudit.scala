package wvlet.lang.compiler.query

/**
  * Who a statement sent to an external engine runs for: the Wvlet user and the server query id.
  * Connectors attach [[text]] to each statement (Snowflake's `QUERY_TAG`, Trino's client tags), so
  * the engine's query history traces back to a person. Identity only: the engine still authorizes
  * the connection's own credential.
  */
case class QueryAudit(user: String, queryId: String):
  /**
    * `wvlet:user=<user>,wvlet:query_id=<id>`, with `%`, `,`, `=` and non-printable-ASCII
    * percent-encoded. Each comma-separated part keeps the prefix, since Trino splits client tags on
    * commas
    */
  def text: String =
    s"wvlet:user=${QueryAudit.encode(user)},wvlet:query_id=${QueryAudit.encode(queryId)}"

object QueryAudit:
  private val ambient = ThreadLocal[QueryAudit]()

  /** The audit of the query the current thread runs for */
  def current: Option[QueryAudit] = Option(ambient.get())

  /** Run `body` with `audit` (None for none) as the current thread's audit */
  def withCurrent[A](audit: Option[QueryAudit])(body: => A): A =
    val prev = ambient.get()
    audit match
      case Some(a) =>
        ambient.set(a)
      case None =>
        ambient.remove()
    try body
    finally
      if prev == null then
        ambient.remove()
      else
        ambient.set(prev)

  /** `task` running with the current thread's audit, for handing work to another thread */
  def inherit[A](task: () => A): () => A =
    val audit = current
    () => withCurrent(audit)(task())

  /** `task` running with the current thread's audit, for handing work to an executor */
  def inherit(task: Runnable): Runnable =
    val audit = current
    () => withCurrent(audit)(task.run())

  private[query] def encode(s: String): String =
    val b = StringBuilder()
    s.getBytes("UTF-8")
      .foreach { byte =>
        val c = (byte & 0xff).toChar
        if c > ' ' && c < 0x7f && c != '%' && c != ',' && c != '=' then
          b += c
        else
          b ++= f"%%${byte & 0xff}%02X"
      }
    b.result()

end QueryAudit
