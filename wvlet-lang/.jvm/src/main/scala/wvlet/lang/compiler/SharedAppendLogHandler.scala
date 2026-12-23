package wvlet.lang.compiler

import wvlet.uni.log.FileLogHandler
import wvlet.uni.log.FileLogHandlerConfig
import wvlet.uni.log.LogFormatter
import wvlet.uni.log.LogRecord

import java.util.logging as jl
import scala.util.control.NonFatal

/**
  * A [[FileLogHandler]] that writes the lines of concurrent threads in groups, since each write
  * opens and closes the file. While one thread writes, the lines of the others gather in the next
  * group, which one of them then writes. The file keeps the order in which the lines came, and
  * `publish` returns after its line is written.
  */
class SharedAppendLogHandler(config: FileLogHandlerConfig)
    extends FileLogHandler(config.withFormatter(SharedAppendLogHandler.FormattedLines)):
  import SharedAppendLogHandler.*

  // Guards the fields below, and is never held during a write
  private val lock    = Object()
  private var next    = LineGroup()
  private var writing = false

  override def publish(record: jl.LogRecord): Unit =
    if isLoggable(record) then
      try
        writeLine(config.formatter.format(record))
      catch
        case NonFatal(e) =>
          reportError(null, Exception(e.getMessage, e), jl.ErrorManager.FORMAT_FAILURE)

  private def writeLine(line: String): Unit =
    // An interrupted thread can neither wait nor write to the file, so a cancelled query's thread
    // would lose its line and the others' in its group
    var interrupted = Thread.interrupted()
    try
      val group  = lock.synchronized(next.add(line))
      val writes = lock.synchronized:
        while !group.written && writing do
          try
            lock.wait()
          catch
            case _: InterruptedException =>
              interrupted = true
        if !group.written then
          writing = true
          next = LineGroup()
        !group.written
      if writes then
        try super.publish(jl.LogRecord(jl.Level.SEVERE, group.lines))
        finally lock.synchronized:
            group.written = true
            writing = false
            lock.notifyAll()
    finally
      if interrupted then
        Thread.currentThread().interrupt()

end SharedAppendLogHandler

object SharedAppendLogHandler:
  private class LineGroup:
    private val text     = StringBuilder()
    var written: Boolean = false

    def add(line: String): LineGroup =
      if text.nonEmpty then
        text.append('\n')
      text.append(line)
      this

    def lines: String = text.toString

  private object FormattedLines extends LogFormatter:
    override def formatLog(r: LogRecord): String = r.getMessage
    override def format(r: jl.LogRecord): String = r.getMessage
