package wvlet.lang.compiler

import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.log.FileLogHandlerConfig
import wvlet.uni.log.LogFormatter.BareFormatter
import wvlet.uni.log.LogLevel
import wvlet.uni.log.Logger
import wvlet.uni.test.UniTest

import java.util.concurrent.atomic.AtomicInteger

class SharedAppendLogHandlerTest extends UniTest:

  private def linesLoggedBy(name: String)(body: (Logger, IOPath) => Unit): Seq[String] =
    val dir     = FileSystem.createTempDirectory("shared-append-log")
    val file    = dir / "out.log"
    val handler = SharedAppendLogHandler(FileLogHandlerConfig(file).withFormatter(BareFormatter))
    val logger  = Logger(s"wvlet.lang.test.${name}")
    logger.resetHandler(handler)
    logger.setLogLevel(LogLevel.INFO)
    try
      body(logger, file)
      // Read before the close: a line is in the file once its log call returns
      FileSystem.readString(file).linesIterator.toSeq
    finally
      handler.close()
      logger.clearAllHandlers
      FileSystem.deleteRecursively(dir)

  private def inThreads(n: Int)(body: Int => Unit): Unit =
    val threads = (0 until n).map(i => Thread(() => body(i)))
    threads.foreach(_.start())
    threads.foreach(_.join())

  test("should write every line once and keep each thread's order") {
    val lines =
      linesLoggedBy("order") { (logger, _) =>
        inThreads(8)(t => (0 until 200).foreach(i => logger.info(s"${t}:${i}")))
      }
    lines.size shouldBe 1600
    (0 until 8).foreach: t =>
      lines.filter(_.startsWith(s"${t}:")) shouldBe (0 until 200).map(i => s"${t}:${i}")
  }

  test("should have a line in the file when its log call returns") {
    val missing = AtomicInteger()
    linesLoggedBy("returned") { (logger, file) =>
      inThreads(6) { t =>
        (0 until 50).foreach: i =>
          logger.info(s"${t}:${i}")
          if !FileSystem.readString(file).linesIterator.contains(s"${t}:${i}") then
            missing.incrementAndGet()
      }
    }
    missing.get shouldBe 0
  }

  test("should write the lines of interrupted threads and keep their interrupts") {
    val kept  = AtomicInteger()
    val lines =
      linesLoggedBy("interrupt") { (logger, _) =>
        inThreads(8) { t =>
          (0 until 50).foreach: i =>
            if t % 2 == 0 then
              Thread.currentThread().interrupt()
            logger.info(s"${t}:${i}")
            if Thread.interrupted() then
              kept.incrementAndGet()
        }
      }
    lines.size shouldBe 400
    kept.get shouldBe 200
  }

end SharedAppendLogHandlerTest
