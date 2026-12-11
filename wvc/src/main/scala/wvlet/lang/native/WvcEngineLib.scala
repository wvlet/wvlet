package wvlet.lang.native

import wvlet.lang.api.StatusCode
import wvlet.lang.embedded.WvletEmbed
import wvlet.uni.log.LogSupport
import wvlet.uni.weaver.Weaver

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import scala.scalanative.unsafe.*

/**
  * Options of `wvlet_engine_open`, given as a JSON object
  *
  * @param baseDir
  *   the folder that relative file paths resolve against
  */
case class WvcEngineConfig(baseDir: String = ".")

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

  private val okJson = """{"success":true}"""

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

  /**
    * Open an engine
    *
    * @param configJson
    *   a JSON object such as `{"baseDir":"data"}`, or NULL / an empty string for the defaults
    * @return
    *   a positive handle, or 0 when the config is not valid
    */
  @exported("wvlet_internal_engine_open")
  def engineOpen(configJson: CString): Long =
    try
      val text =
        if configJson == null then
          ""
        else
          fromCString(configJson).trim
      val config =
        if text.isEmpty then
          WvcEngineConfig()
        else
          Weaver.of[WvcEngineConfig].fromJson(text)
      val handle = nextHandle.getAndIncrement()
      engines.put(handle, WvletEmbed.open(config.baseDir))
      handle
    catch
      case e: Throwable =>
        WvcLib.warnError(e)
        0L

  /** Register a table from a file or folder. Returns `{"success":true}` or an error JSON */
  @exported("wvlet_internal_engine_register_table")
  def engineRegisterTable(handle: Long, name: CString, path: CString): CString = respond {
    engineOf(handle).registerTable(fromCString(name), fromCString(path))
    okJson
  }

  /**
    * Run Wvlet statements and return `{"success":true,"result":{"columns":[...],"rows":[...]}}`, or
    * an error JSON
    */
  @exported("wvlet_internal_engine_query_json")
  def engineQueryJson(handle: Long, query: CString): CString = respond {
    val result = engineOf(handle).query(fromCString(query))
    s"""{"success":true,"result":${result.toJson}}"""
  }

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
