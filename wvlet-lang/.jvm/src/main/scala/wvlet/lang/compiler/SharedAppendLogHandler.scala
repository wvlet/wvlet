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
  private val lock           = Object()
  private var next           = LineGroup()
  private var writer: Thread = null

  override def publish(record: jl.LogRecord): Unit =
    if isLoggable(record) then
      try
        writeLine(config.formatter.format(record))
      catch
        case NonFatal(e) =>
          reportError(null, Exception(e.getMessage, e), jl.ErrorManager.FORMAT_FAILURE)

  // The handler's level and filter have accepted each line of a group
  override def isLoggable(record: jl.LogRecord): Boolean =
    record.isInstanceOf[FormattedRecord] || super.isLoggable(record)

  private def append(lines: String): Unit = super.publish(FormattedRecord(lines))

  private def writeLine(line: String): Unit =
    if lock.synchronized(writer eq Thread.currentThread()) then
      // Logged by the write itself, such as by an error manager: waiting would never end
      append(line)
    else
      val group = joinGroup(line)
      if lock.synchronized(writer eq Thread.currentThread()) then
        var written = false
        try
          append(group.lines)
          written = true
        finally
          lock.synchronized:
            group.written = written
            group.ended = true
            writer = null
            lock.notifyAll()
      else if !group.written then
        // A fatal error stopped the group's writer
        writeLine(line)

  /**
    * Adds the line to the next group, and returns the group when it has ended or when this thread
    * became its writer
    */
  private def joinGroup(line: String): LineGroup =
    var interrupted = false
    try lock.synchronized:
        val group = next
        group.add(line)
        while !group.ended && writer != null do
          try
            lock.wait()
          catch
            case _: InterruptedException =>
              interrupted = true
        if !group.ended then
          next = LineGroup()
          writer = Thread.currentThread()
        group
    finally
      if interrupted then
        Thread.currentThread().interrupt()

end SharedAppendLogHandler

object SharedAppendLogHandler:
  private class LineGroup:
    private val text     = StringBuilder()
    var ended: Boolean   = false
    var written: Boolean = false

    def add(line: String): Unit = text.append(line).append('\n')

    // The handler ends each write with a line break
    def lines: String = text.substring(0, text.length - 1)

  private class FormattedRecord(lines: String) extends jl.LogRecord(jl.Level.SEVERE, lines)

  private object FormattedLines extends LogFormatter:
    override def formatLog(r: LogRecord): String = r.getMessage
    override def format(r: jl.LogRecord): String = r.getMessage
