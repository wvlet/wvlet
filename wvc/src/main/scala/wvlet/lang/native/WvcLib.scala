package wvlet.lang.native

import wvlet.uni.log.LogSupport
import wvlet.uni.weaver.Weaver
import wvlet.uni.weaver.codec.PrimitiveWeaver.given
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.SourceLocation
import wvlet.lang.api.LinePosition
import wvlet.lang.api.StatusCode
import wvlet.lang.api.v1.compile.CompileResponse
import wvlet.lang.api.v1.compile.CompileError
import wvlet.lang.api.v1.compile.ErrorLocation

import java.nio.charset.StandardCharsets
import scala.scalanative.unsafe.*
import scala.scalanative.libc.stdlib
import scala.scalanative.libc.string
import scala.scalanative.unsigned.*

/**
  * Compile entry points of libwvlet. The public C symbols (`wvlet_compile_main`,
  * `wvlet_compile_query`, `wvlet_compile_query_json`) are defined in wvc-lib's
  * `scala-native/wvlet_lib.c`, which starts the Scala Native runtime on the first call and then
  * forwards to the `wvlet_internal_*` functions below.
  */
object WvcLib extends LogSupport:

  /**
    * Copy a string into a `malloc`-ed, NUL-terminated UTF-8 buffer. The host releases it with
    * `wvlet_free_string`.
    */
  private[native] def toCString(str: String): CString =
    val bytes  = str.getBytes(StandardCharsets.UTF_8)
    val buffer = stdlib.malloc(bytes.length + 1).asInstanceOf[CString]
    if bytes.nonEmpty then
      string.memcpy(buffer, bytes.at(0), bytes.length.toCSize)
    buffer(bytes.length) = 0.toByte
    buffer

  /**
    * Log a failure without its stack trace: formatting an exception in the logger throws on Scala
    * Native, and an exception escaping an exported function aborts the host process.
    */
  private[native] def warnError(e: Throwable): Unit =
    try
      warn(s"${e.getClass.getName}: ${e.getMessage}")
    catch
      case _: Throwable =>
        ()

  /** The error object of libwvlet's JSON responses, with the source location when known */
  private[native] def compileErrorOf(e: Throwable): CompileError =
    e match
      case e: WvletLangException =>
        val loc         = e.sourceLocation
        val locationOpt =
          if loc != SourceLocation.NoSourceLocation then
            Some(
              ErrorLocation(
                path = loc.path,
                fileName = loc.fileName,
                line = loc.position.line,
                column = loc.position.column,
                lineContent = Option(loc.codeLineAt).filter(_.nonEmpty)
              )
            )
          else
            None
        CompileError(statusCode = e.statusCode, message = e.getMessage, location = locationOpt)
      case e: Throwable =>
        CompileError(
          statusCode = StatusCode.INTERNAL_ERROR,
          message = Option(e.getMessage).getOrElse(e.getClass.getName)
        )

  /** `{"success":false,"error":{...}}` for the given failure */
  private[native] def errorJson(e: Throwable): String =
    s"""{"success":false,"error":${Weaver.of[CompileError].toJson(compileErrorOf(e))}}"""

  /**
    * Run WvcMain with the given arguments
    * @param argJson
    *   json string representing command line arguments ["arg1", "arg2", ...]
    * @return
    */
  @exported("wvlet_internal_compile_main")
  def compile_main(argJson: CString): Int =
    try
      val json = fromCString(argJson)
      val args = summon[Weaver[Array[String]]].fromJson(json)
      WvcMain.main(args)
      0
    catch
      case e: Throwable =>
        warnError(e)
        1

  /**
    * Compile a Wvlet query and return the SQL as a string
    * @param argJson
    *   json string representing command line arguments ["arg1", "arg2", ...]
    * @return
    *   generated SQL as a CString (allocated on heap, managed by GC)
    */
  @exported("wvlet_internal_compile_query")
  def compile_query(argJson: CString): CString =
    try
      val json     = fromCString(argJson)
      val args     = summon[Weaver[Array[String]]].fromJson(json)
      val (sql, _) = WvcMain.compileWvletQuery(args)
      toCString(sql)
    catch
      case e: Throwable =>
        warnError(e)
        // Return empty string on error
        toCString("")

  /**
    * Compile a Wvlet query and return the result as JSON
    * @param argJson
    *   json string representing command line arguments ["arg1", "arg2", ...]
    * @return
    *   JSON string with compilation result: Success: {"success": true, "sql": "..."} Error:
    *   {"success": false, "error": {"code": "...", "statusType": "...", "message": "...",
    *   "location": {...}}} Status types: Success, UserError, InternalError, ResourceExhausted
    */
  @exported("wvlet_internal_compile_query_json")
  def compile_query_json(argJson: CString): CString =
    try
      val json = fromCString(argJson)
      val args = summon[Weaver[Array[String]]].fromJson(json)

      val response =
        try
          val (sql, _) = WvcMain.compileWvletQuery(args)
          CompileResponse(success = true, sql = Some(sql))
        catch
          case e: Throwable =>
            CompileResponse(success = false, error = Some(compileErrorOf(e)))

      // Convert response to JSON
      val responseJson = Weaver.of[CompileResponse].toJson(response)
      toCString(responseJson)
    catch
      case e: Throwable =>
        warnError(e)
        // Return error response as JSON even if JSON serialization fails
        val errorResponse = CompileResponse(
          success = false,
          error = Some(
            CompileError(
              statusCode = StatusCode.COMPILATION_FAILURE,
              message = Option(e.getMessage).getOrElse(
                "Failed to serialize compilation result to JSON"
              )
            )
          )
        )
        // Use MessageCodec for consistent JSON formatting
        val errorJson = Weaver.of[CompileResponse].toJson(errorResponse)
        toCString(errorJson)

end WvcLib
