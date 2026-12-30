package wvlet.lang.native

import wvlet.lang.api.StatusCode
import wvlet.lang.embedded.WvletEmbed
import wvlet.lang.embedded.WvletEmbedConfig
import wvlet.lang.embedded.WvletQueryOptions
import wvlet.lang.engine.udf.JsonUserFunction
import wvlet.uni.log.LogSupport

import java.nio.charset.StandardCharsets
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import scala.scalanative.libc.stdlib
import scala.scalanative.libc.string
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

/**
  * Run entry points of libwvlet: an embedded [[WvletEmbed]] engine behind integer handles. The
  * public C symbols (`wvlet_engine_*`, `wvlet_free_string`) are defined in wvc-lib's
  * `scala-native/wvlet_lib.c` and declared in `wvlet.h`.
  *
  * Engines live in a registry keyed by handle, so the GC keeps each one reachable until the host
  * closes it. Any host thread may call these functions; calls on one engine run one at a time.
  */
object WvcEngineLib extends LogSupport:
  private val engines    = ConcurrentHashMap[Long, WvletEmbed]()
  private val nextHandle = AtomicLong(1)

  private def engineOf(handle: Long): WvletEmbed = Option(engines.get(handle)).getOrElse(
    throw StatusCode.INVALID_ARGUMENT.newException(s"Unknown or closed wvlet engine: ${handle}")
  )

  /** Run `body` and return its JSON, or the error JSON when it throws */
  private def respond(body: => String): CString =
    val json =
      try
        body
      catch
        case e: Throwable =>
          WvcLib.errorJson(e)
    WvcLib.toCString(json)

  private def textOf(s: CString): String =
    if s == null then
      ""
    else
      fromCString(s, StandardCharsets.UTF_8)

  private def open(configJson: CString): Long =
    val config = WvletEmbedConfig.fromJson(textOf(configJson))
    val engine = WvletEmbed.open(
      if config.client == WvletEmbedConfig.DefaultClient then
        config.withClient("c")
      else
        config
    )
    val handle = nextHandle.getAndIncrement()
    engines.put(handle, engine)
    handle

  /**
    * Open an engine
    *
    * @param configJson
    *   a JSON object of [[WvletEmbedConfig]] options such as `{"baseDir":"data"}`, or NULL / an
    *   empty string for the defaults
    * @return
    *   a positive handle, or 0 when the engine can't open
    */
  @exported("wvlet_internal_engine_open")
  def engineOpen(configJson: CString): Long =
    try
      open(configJson)
    catch
      case e: Throwable =>
        WvcLib.warnError(e)
        0L

  /** Open an engine as [[engineOpen]] does, and return `{"success":true,"engine":1}` or an error */
  @exported("wvlet_internal_engine_open_json")
  def engineOpenJson(configJson: CString): CString = respond {
    s"""{"success":true,"engine":${open(configJson)}}"""
  }

  /** Stop the call that runs on another thread. Returns 0, or -1 for an unknown or closed handle */
  @exported("wvlet_internal_engine_cancel")
  def engineCancel(handle: Long): Int =
    Option(engines.get(handle)) match
      case Some(engine) =>
        engine.cancel()
        0
      case None =>
        -1

  /**
    * Run Wvlet statements with the [[WvletQueryOptions]] of `optionsJson` (NULL for the defaults),
    * and return `{"success":true,"result":{"columns":[...],"rows":[...]}}`, or an error JSON
    */
  @exported("wvlet_internal_engine_query_json")
  def engineQueryJson(handle: Long, query: CString, optionsJson: CString): CString = respond {
    val engine = engineOf(handle)
    if query == null then
      throw StatusCode.INVALID_ARGUMENT.newException("A query needs a text")
    val result = engine.query(textOf(query), WvletQueryOptions.fromJson(textOf(optionsJson)))
    s"""{"success":true,"result":${result.toJson}}"""
  }

  /**
    * Run Wvlet statements and pass the rows of the last query to `callback` (a
    * `wvlet_arrow_batch_callback`) as Arrow IPC streams. Returns `{"success":true}` or an error
    * JSON
    */
  @exported("wvlet_internal_engine_query_arrow")
  def engineQueryArrow(
      handle: Long,
      query: CString,
      optionsJson: CString,
      callback: Ptr[Byte],
      userData: Ptr[Byte]
  ): CString = respond {
    val engine = engineOf(handle)
    if query == null || callback == null then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException("An Arrow query needs a query text and a callback")
    val options = WvletQueryOptions.fromJson(textOf(optionsJson))
    engine.queryArrow(fromCString(query, StandardCharsets.UTF_8), options) { (stream, _) =>
      // The GC may run during the blocking call, so the host reads a copy outside its heap
      val data = stdlib.malloc(stream.length.toCSize)
      if data == null then
        throw StatusCode
          .RESOURCE_EXHAUSTED
          .newException(s"No memory for a result batch of ${stream.length} bytes")
      try
        string.memcpy(data, stream.at(0), stream.length.toCSize)
        if WvcUdfExtern.wvlet_internal_call_arrow_batch(
            callback,
            userData,
            data,
            stream.length.toLong
          ) != 0
        then
          throw StatusCode.QUERY_CANCELLED.newException("The caller stopped reading the result")
      finally
        stdlib.free(data)
    }
    """{"success":true}"""
  }

  /**
    * Register a user-defined function that the host computes with `callback` (a
    * `wvlet_function_callback`), declared by a [[JsonUserFunction]] spec. Returns
    * `{"success":true}` or an error JSON
    */
  @exported("wvlet_internal_engine_create_function")
  def engineCreateFunction(
      handle: Long,
      spec: CString,
      callback: Ptr[Byte],
      userData: Ptr[Byte]
  ): CString = respond {
    val engine = engineOf(handle)
    if spec == null || callback == null then
      throw StatusCode.INVALID_ARGUMENT.newException("A function needs a spec and a callback")
    val f =
      JsonUserFunction.fromSpec(fromCString(spec, StandardCharsets.UTF_8)) { batch =>
        callHost(callback, userData, batch)
      }
    engine.registerFunction(f)
    """{"success":true}"""
  }

  /**
    * Register a user-defined function that the host computes with `callback` (a
    * `wvlet_arrow_function_callback`) over Arrow C Data Interface batches ([[WvcArrow]]), declared
    * by a [[JsonUserFunction]] spec. Returns `{"success":true}` or an error JSON
    */
  @exported("wvlet_internal_engine_create_arrow_function")
  def engineCreateArrowFunction(
      handle: Long,
      spec: CString,
      callback: Ptr[Byte],
      userData: Ptr[Byte]
  ): CString = respond {
    val engine = engineOf(handle)
    if spec == null || callback == null then
      throw StatusCode.INVALID_ARGUMENT.newException("A function needs a spec and a callback")
    engine.registerFunction(
      WvcArrow.function(fromCString(spec, StandardCharsets.UTF_8), callback, userData)
    )
    """{"success":true}"""
  }

  /** Remove a user-defined function. Returns 0, or -1 for an unknown or closed handle */
  @exported("wvlet_internal_engine_drop_function")
  def engineDropFunction(handle: Long, name: CString): Int =
    Option(engines.get(handle)) match
      case Some(engine) if name != null =>
        try
          engine.unregisterFunction(fromCString(name, StandardCharsets.UTF_8))
          0
        catch
          case e: Throwable =>
            WvcLib.warnError(e)
            -1
      case _ =>
        -1

  /** Compute one batch with the host's callback: its answer, or an exception with its message */
  private def callHost(callback: Ptr[Byte], userData: Ptr[Byte], batch: String): String =
    val input = WvcLib.toCString(batch)
    val error = stackalloc[CString]()
    !error = null
    val out = WvcUdfExtern.wvlet_internal_call_function(callback, userData, input, error)
    try
      if !error != null then
        throw RuntimeException(fromCString(!error, StandardCharsets.UTF_8))
      if out == null then
        throw RuntimeException(
          "set no result; a callback calls wvlet_function_set_result or wvlet_function_set_error"
        )
      fromCString(out, StandardCharsets.UTF_8)
    finally
      stdlib.free(input)
      stdlib.free(out)
      stdlib.free(!error)

  /** Close an engine. Returns 0, or -1 for an unknown or already closed handle */
  @exported("wvlet_internal_engine_close")
  def engineClose(handle: Long): Int =
    Option(engines.remove(handle)) match
      case Some(engine) =>
        try
          engine.close()
          0
        catch
          case e: Throwable =>
            WvcLib.warnError(e)
            0
      case None =>
        -1

end WvcEngineLib

/** The C side of user-defined function calls, in `scala-native/wvlet_udf.c` */
@extern
private object WvcUdfExtern:
  // Blocking for the reason below
  @blocking
  def wvlet_internal_call_arrow_batch(
      callback: Ptr[Byte],
      userData: Ptr[Byte],
      data: Ptr[Byte],
      size: Long
  ): CInt = extern

  // Blocking: the host's callback may wait (e.g. for Python's GIL), and the GC must not wait for it
  @blocking
  def wvlet_internal_call_function(
      callback: Ptr[Byte],
      userData: Ptr[Byte],
      batch: CString,
      error: Ptr[CString]
  ): CString = extern
