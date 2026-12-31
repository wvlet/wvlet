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
package wvlet.lang.api

enum StatusType:
  // Success status
  case Success
  // User or query errors, which is not retryable
  case UserError
  // Internal errors, which is usually retryable
  case InternalError
  // Insufficient resources to complete the task. Users can retry after the resource is available
  case ResourceExhausted

/**
  * The standard error code for throwing exceptions
  * @param statusType
  */
enum StatusCode(statusType: StatusType):

  case OK extends StatusCode(StatusType.Success)
  // Used for successful exit by throwing an Exception
  case EXIT_SUCCESSFULLY extends StatusCode(StatusType.Success)

  // User errors
  case SYNTAX_ERROR extends StatusCode(StatusType.UserError)
  case TYPE_ERROR   extends StatusCode(StatusType.UserError)

  case INVALID_ARGUMENT        extends StatusCode(StatusType.UserError)
  case SCHEMA_NOT_FOUND        extends StatusCode(StatusType.UserError)
  case TABLE_NOT_FOUND         extends StatusCode(StatusType.UserError)
  case CATALOG_NOT_FOUND       extends StatusCode(StatusType.UserError)
  case COLUMN_NOT_FOUND        extends StatusCode(StatusType.UserError)
  case PARTIAL_QUERY_NOT_FOUND extends StatusCode(StatusType.UserError)
  case STAGE_NOT_FOUND         extends StatusCode(StatusType.UserError)
  case FLOW_NOT_FOUND          extends StatusCode(StatusType.UserError)
  case MODEL_NOT_FOUND         extends StatusCode(StatusType.UserError)
  // No `extend <name> as <type class>[A]` statement for a `cast as <name>`
  case TYPE_CLASS_MAPPING_NOT_FOUND extends StatusCode(StatusType.UserError)
  // A function the target engine does not bind (e.g. a DuckDB-only function on the wvlet engine)
  case FUNCTION_NOT_FOUND                extends StatusCode(StatusType.UserError)
  case INVALID_MODEL_CONFIG              extends StatusCode(StatusType.UserError)
  case OPERATION_TIMED_OUT               extends StatusCode(StatusType.UserError)
  case PARTIAL_QUERY_COLUMN_MISSING      extends StatusCode(StatusType.UserError)
  case PARTIAL_QUERY_INVALID_BODY        extends StatusCode(StatusType.UserError)
  case RECURSIVE_MODEL_REFERENCE         extends StatusCode(StatusType.UserError)
  case CYCLIC_SYMBOL_REFERENCE           extends StatusCode(StatusType.UserError)
  case MODEL_EXPANSION_LIMIT_EXCEEDED    extends StatusCode(StatusType.UserError)
  case RECURSIVE_FUNCTION_REFERENCE      extends StatusCode(StatusType.UserError)
  case INVALID_LOOP_ITERABLE             extends StatusCode(StatusType.UserError)
  case RECURSIVE_PARTIAL_QUERY_REFERENCE extends StatusCode(StatusType.UserError)
  case INLINE_EXPANSION_LIMIT_EXCEEDED   extends StatusCode(StatusType.UserError)
  // An expression nested deeper than the thread's stack can compile or run
  case EXPRESSION_DEPTH_LIMIT_EXCEEDED extends StatusCode(StatusType.UserError)
  case NOT_A_RELATION                  extends StatusCode(StatusType.UserError)
  case FILE_NOT_FOUND                  extends StatusCode(StatusType.UserError)
  // A connector type whose module is not on the classpath (e.g. DuckDB in the CLI)
  case CONNECTOR_NOT_INSTALLED extends StatusCode(StatusType.UserError)
  case SCHEMA_ALREADY_EXISTS   extends StatusCode(StatusType.UserError)
  case SCHEMA_DRIFT_DETECTED   extends StatusCode(StatusType.UserError)
  case TABLE_ALREADY_EXISTS    extends StatusCode(StatusType.UserError)
  case UNAUTHENTICATED         extends StatusCode(StatusType.UserError)
  case PERMISSION_DENIED       extends StatusCode(StatusType.UserError)
  // A user-defined function failed: it threw, or returned a value of another type or row count
  case UDF_ERROR extends StatusCode(StatusType.UserError)

  // A query that the server doesn't know, or that belongs to someone else
  case QUERY_NOT_FOUND extends StatusCode(StatusType.UserError)
  // An API token that the server doesn't know, or that belongs to someone else
  case TOKEN_NOT_FOUND extends StatusCode(StatusType.UserError)
  // The rows of a query are gone: nobody read them for a while, or its result was closed
  case RESULT_EXPIRED extends StatusCode(StatusType.UserError)

  case NOT_IMPLEMENTED              extends StatusCode(StatusType.UserError)
  case NON_RETRYABLE_INTERNAL_ERROR extends StatusCode(StatusType.UserError)
  case COMPILATION_FAILURE          extends StatusCode(StatusType.UserError)
  case UNEXPECTED_STATE             extends StatusCode(StatusType.UserError)
  case QUERY_EXECUTION_FAILURE      extends StatusCode(StatusType.UserError)
  // The user cancelled the running query, e.g., with Ctrl-C in the REPL
  case QUERY_CANCELLED extends StatusCode(StatusType.UserError)

  case TEST_FAILED extends StatusCode(StatusType.UserError)
  // The command of a task on a machine ended with an exit code other than 0
  case TASK_FAILED extends StatusCode(StatusType.UserError)
  // A log record written by a newer format version, or with an operation tag this build doesn't
  // know; replay stops rather than skipping it
  case UNSUPPORTED_LOG_FORMAT extends StatusCode(StatusType.UserError)
  // A commit that a concurrent commit invalidated, such as a copy-on-write `delete` of a table
  // that another writer appended to after the delete read it; running the statement again may
  // succeed
  case COMMIT_CONFLICT extends StatusCode(StatusType.UserError)
  // A merge of two L-Store branches that changed the same files differently: it is staged until its
  // conflicts are resolved, so running the statement again doesn't help
  case MERGE_CONFLICT extends StatusCode(StatusType.UserError)
  // A read of an L-Store version below its retention floor, whose files expiry may have deleted
  case VERSION_EXPIRED extends StatusCode(StatusType.UserError)
  // A read or advance of an L-Store subscription whose consumer lagged past its max_lag, so expiry
  // stopped keeping the changes after its cursor
  case SUBSCRIPTION_EXPIRED        extends StatusCode(StatusType.UserError)
  case SUBSCRIPTION_NOT_FOUND      extends StatusCode(StatusType.UserError)
  case SUBSCRIPTION_ALREADY_EXISTS extends StatusCode(StatusType.UserError)

  case INTERNAL_ERROR extends StatusCode(StatusType.InternalError)
  // A flow activation sink failed to deliver the stage output (e.g. a webhook returned an
  // error status); the stage attempt is retried per its retry policy
  case ACTIVATION_FAILED extends StatusCode(StatusType.InternalError)
  // A log record failed its checksum or is truncated
  case CORRUPTED_LOG_RECORD extends StatusCode(StatusType.InternalError)
  // A data file that a catalog names is missing, or its size or checksum differs from its entry
  case CORRUPTED_DATA_FILE extends StatusCode(StatusType.InternalError)
  // An exchange page between distributed tasks failed its checksum, is truncated, or has another
  // codec version
  case CORRUPTED_EXCHANGE_PAGE extends StatusCode(StatusType.InternalError)
  // A result batch of the native query protocol failed its checksum or is truncated
  case CORRUPTED_RESULT_BATCH extends StatusCode(StatusType.InternalError)
  // An OLTP log writer whose epoch a newer writer took; it can't acknowledge commits any more
  case LOG_FENCED extends StatusCode(StatusType.InternalError)
  // A commit whose store lost its log before it heard whether the log has it. The next writer may
  // find it there, so it must not be sent again without a look at the rows
  case COMMIT_RESULT_UNKNOWN extends StatusCode(StatusType.InternalError)
  // A server job that was queued or running when the server stopped; it is not run again
  case SERVER_RESTARTED extends StatusCode(StatusType.InternalError)
  // An execution of a flow run that another one took over, or whose run was deleted; it stops
  case FLOW_RUN_LOST extends StatusCode(StatusType.InternalError)
  // The server or another worker can't reach a cluster worker at its address
  case WORKER_UNREACHABLE extends StatusCode(StatusType.InternalError)
  // The runner of a machine stopped answering while it ran the task
  case RUNNER_LOST extends StatusCode(StatusType.InternalError)

  // No process that the server launched for a task of a pool started it. The command never ran
  case LAUNCH_FAILED extends StatusCode(StatusType.InternalError)

  case RESOURCE_EXHAUSTED extends StatusCode(StatusType.ResourceExhausted)

  def isUserError: Boolean     = statusType == StatusType.UserError
  def isInternalError: Boolean = statusType == StatusType.InternalError
  def isSuccess: Boolean       = statusType == StatusType.Success

  /**
    * Whether the error is a bug of Wvlet. [[isUserError]] is true for the last two of these codes
    */
  def isBug: Boolean =
    this == INTERNAL_ERROR || this == NON_RETRYABLE_INTERNAL_ERROR || this == UNEXPECTED_STATE

  def name: String                                  = this.toString
  def newException(msg: String): WvletLangException = WvletLangException(this, msg)
  def newException(msg: String, cause: Throwable): WvletLangException = WvletLangException(
    this,
    msg,
    SourceLocation.NoSourceLocation,
    cause
  )

  def newException(msg: String, sourceLocation: SourceLocation): WvletLangException =
    if this == StatusCode.SYNTAX_ERROR then
      StatusCode.newException(SyntaxError(msg, sourceLocation))
    else
      WvletLangException(this, messageAt(msg, sourceLocation), sourceLocation)

  private def messageAt(msg: String, sourceLocation: SourceLocation): String =
    s"[${this.name}] ${msg}${StatusCode.frameOf(sourceLocation)}"

end StatusCode

object StatusCode:
  /** The source line and the place in it, as shown after a message */
  private def frameOf(sourceLocation: SourceLocation): String =
    val locString = s"${sourceLocation.locationString}"
    val column    = sourceLocation.position.map(_.column).getOrElse(1)
    // The line may quote a presigned URL
    val line = UrlRedaction.redact(sourceLocation.codeLineAt)
    if locString.isEmpty then
      ""
    else if line.isEmpty then
      s" (${locString})"
    else
      var pos = 0
      for i <- 0 until column.min(line.length) do
        if line(i) == '\t' then
          pos += 4
        else
          pos += 1
      s"\n${line} (${locString})\n${" " * (pos - 1)}^\n"

  /**
    * `e` with its place, also the one in its message, changed to `location`. It has a stack trace
    * of its own: reading the one of `e` fails in a Scala Native library
    */
  def relocated(e: WvletLangException, location: SourceLocation): WvletLangException =
    e.syntaxError match
      case Some(s) =>
        newException(s.copy(location = location, length = 1)).copy(cause = e.cause)
      case None =>
        e.copy(
          message = e.message.replace(frameOf(e.sourceLocation), frameOf(location)),
          sourceLocation = location
        )

  def newException(e: SyntaxError): WvletLangException = WvletLangException(
    SYNTAX_ERROR,
    s"[${SYNTAX_ERROR.name}] ${e.format}",
    e.location,
    syntaxError = Some(e)
  )

end StatusCode
