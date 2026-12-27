package wvlet.lang.compiler

import wvlet.lang.api.StatusCode

/**
  * Cooperative cancellation of the running query. Long-running loops (engine batch pulls, Trino
  * pages, DuckDB calls on Node.js) call [[check]] so that Ctrl-C in the REPL can stop a query that
  * runs on the caller's thread.
  *
  * Only Node.js raises the flag (see the JS [[QueryCancelCompat]]). The JVM and Native run REPL
  * queries on a thread and cancel them through the thread, so [[isRequested]] is a constant `false`
  * there and [[check]] costs nothing.
  */
object QueryCancel extends QueryCancelCompat:

  /**
    * Throw a QUERY_CANCELLED error if the user asked to cancel the running query, or
    * OPERATION_TIMED_OUT if it is past its timeout
    */
  def check(): Unit =
    if isRequested then
      throw cancelled()
    checkTimeout()

  /**
    * Run the query `body`, stopping it with OPERATION_TIMED_OUT when it takes longer than
    * `timeoutMillis`: as Ctrl-C does on the JVM and Native, and at its next [[check]] on Node.js
    */
  def withTimeout[A](timeoutMillis: Option[Long])(body: => A): A =
    timeoutMillis match
      case Some(t) =>
        runWithin(t)(body)
      case None =>
        body

  /** The error that a query stopped by its timeout ends with */
  def timedOut(timeoutMillis: Long): Throwable = StatusCode
    .OPERATION_TIMED_OUT
    .newException(s"The query was stopped by its timeout of ${QueryTimeout.format(timeoutMillis)}")

  /** The error that a cancelled query ends with */
  def cancelled(): Throwable = StatusCode.QUERY_CANCELLED.newException("The query was cancelled")
