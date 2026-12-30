package wvlet.lang.compiler

import wvlet.uni.log.FileLogHandlerConfig
import wvlet.uni.log.LogFormatter.SourceCodeLogFormatter
import wvlet.uni.log.Logger

trait WorkEnvCompat:
  self: WorkEnv =>

  def isScalaJS: Boolean = false

  protected def fileLogger(kind: String, fileName: String): Logger =
    val l      = Logger(WorkEnv.loggerNameOf(kind, fileName))
    val config = FileLogHandlerConfig(fileName).withFormatter(SourceCodeLogFormatter)
    l.resetHandler(SharedAppendLogHandler(config))
    l
