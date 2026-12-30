package wvlet.lang.compiler

import wvlet.lang.api.UrlRedaction
import wvlet.uni.io.IO
import wvlet.uni.log.LogLevel
import wvlet.uni.log.Logger

/**
  * Working directory for finding .wv files and target folders for logs and cache
  * @param path
  * @param logLevel
  */
case class WorkEnv(path: String = ".", logLevel: LogLevel = Logger.getDefaultLogLevel)
    extends WorkEnvCompat:

  /**
    * True iff `path` is a folder of a project: it holds `wvlet.json`, a `.wv` file, or one in
    * `models/`, as [[SourceFolders.listWorkFolder]] finds them. On the browser (uni
    * `BrowserFileSystem`) this is naturally `false` because the in-memory FS is empty.
    */
  lazy val hasWvletFiles: Boolean =
    WvletProject.isRoot(path) || SourceIO.holdsWvletFile(path) ||
      SourceIO.holdsWvletFile(s"${path}/${SourceIO.modelsFolder}")

  def targetFolder: String =
    if hasWvletFiles then
      s"${path}/target"
    else
      s"${WorkEnv.homeDirectory}/.cache/wvlet/target"

  /**
    * The default folder of L-Store databases (one per schema) of persistent tables of `wvlet build`
    * and `wvlet flow` on the wvlet engine. The target folder is disposable: tables that can't be
    * rebuilt need an explicit `lstore` or `warehouse`
    */
  def lstoreFolder: String = s"${targetFolder}/lstore"

  def logFile: String   = s"${targetFolder}/wvlet-out.log"
  def errorFile: String = s"${targetFolder}/wvlet-err.log"

  def cacheFolder: String =
    if hasWvletFiles then
      // Use the target folder for the folder containing .wv files
      s"${targetFolder}/.cache/wvlet"
    else
      // Use the global folder at the user home for an arbitrary directory
      s"${WorkEnv.homeDirectory}/.cache/wvlet"

  def saveToCache(path: String, content: String): Unit = SourceIO.writeString(
    s"${cacheFolder}/${path}",
    content
  )

  def loadCache(path: String): Option[VirtualFile] =
    val target = s"${cacheFolder}/${path}"
    if SourceIO.existsFile(target) then
      Some(LocalFile(target))
    else
      None

  val compilerLogger: Logger = Logger("wvlet.lang.runner")

  lazy val errorLogger: Logger =
    val l = fileLogger("error", errorFile)
    l.setLogLevel(logLevel)
    l

  lazy val outLogger: Logger =
    val l = fileLogger("out", logFile)
    l.setLogLevel(logLevel)
    l

  def trace(msg: => Any): Unit = outLogger.trace(msg)

  def debug(msg: => Any): Unit = outLogger.debug(msg)

  def info(msg: => Any): Unit = outLogger.info(msg)

  def warn(msg: => Any): Unit =
    compilerLogger.warn(msg)

    if !isScalaJS then
      outLogger.warn(msg)
      errorLogger.warn(msg)

  inline def logWarn(e: Throwable): Unit =
    val msg = UrlRedaction.redact(e.getMessage)
    compilerLogger.warn(msg)
    if !isScalaJS then
      outLogger.warn(msg)
      errorLogger.warn(msg, e)

  inline def logError(e: Throwable): Unit =
    val msg = e.getMessage
    compilerLogger.error(msg)
    if !isScalaJS then
      outLogger.error(msg)
      // The stack trace prints the messages as they are
      if UrlRedaction.quotesSecret(e) then
        errorLogger.error(msg)
      else
        errorLogger.error(msg, e)

  inline def error(msg: => Any): Unit =
    compilerLogger.error(msg)
    if !isScalaJS then
      outLogger.error(msg)
      errorLogger.error(msg)

end WorkEnv

object WorkEnv:
  // A logger per file: the process shares loggers by name, so with one name the work folder opened
  // last would get the lines of all others
  private[compiler] def loggerNameOf(kind: String, fileName: String): String =
    s"wvlet.lang.runner.${fileName.replace('.', '_')}.${kind}"

  /**
    * The user's home folder on every platform. `sys.props("user.home")` is unset on Node.js, where
    * it would put caches and the REPL history under a `null` folder
    */
  def homeDirectory: String = IO.homeDirectory.path
