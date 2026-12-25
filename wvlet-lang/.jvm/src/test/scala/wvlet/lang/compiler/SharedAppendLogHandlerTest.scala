package wvlet.lang.compiler

import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.log.FileLogHandlerConfig
import wvlet.uni.log.LogFormatter.BareFormatter
import wvlet.uni.log.LogLevel
import wvlet.uni.log.Logger
import wvlet.uni.test.UniTest

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class SharedAppendLogHandlerTest extends UniTest:

  private def linesLoggedBy(
      name: String,
      configure: FileLogHandlerConfig => FileLogHandlerConfig = _.noRotation
  )(body: (Logger, IOPath) => Unit): Seq[String] =
    val dir     = FileSystem.createTempDirectory("shared-append-log")
    val file    = dir / "out.log"
    val config  = configure(FileLogHandlerConfig(file).withFormatter(BareFormatter))
    val handler = SharedAppendLogHandler(config)
    val logger  = Logger(s"wvlet.lang.test.${name}")
    logger.resetHandler(handler)
    logger.setLogLevel(LogLevel.INFO)
    try
      body(logger, file)
      // Read before the close: a line is in the file once its log call returns
      FileSystem.readString(file).linesIterator.toSeq
    finally
      handler.close()
      logger.clearHandlers
      FileSystem.deleteRecursively(dir)

  private def start(body: => Unit): Thread =
    val t = Thread(() => body)
    t.setDaemon(true)
    t.start()
    t

  private def join(threads: Seq[Thread]): Unit = threads.foreach: t =>
    t.join(60000)
    if t.isAlive then
      fail(s"${t.getName} is blocked in a log call")

  private def inThreads(n: Int)(body: Int => Unit): Unit = join(
    (0 until n).map(i => start(body(i)))
  )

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

  test("should write the lines that gathered during a write together, empty ones too") {
    val inWrite = CountDownLatch(1)
    val release = CountDownLatch(1)
    val writes  = AtomicInteger()
    // The handler reads the clock once per write, and once more before the first
    val clock =
      () =>
        if writes.incrementAndGet() == 2 then
          inWrite.countDown()
          release.await(60, TimeUnit.SECONDS)
        0L
    val lines =
      linesLoggedBy("group", _.withClock(clock)) { (logger, _) =>
        val first = start(logger.info("first"))
        inWrite.await(60, TimeUnit.SECONDS) shouldBe true
        val others = Seq("", "a", "").map { line =>
          val t        = start(logger.info(line))
          val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60)
          while t.getState != Thread.State.WAITING && System.nanoTime() < deadline do
            Thread.sleep(1)
          t
        }
        release.countDown()
        join(first +: others)
      }
    lines shouldBe Seq("first", "", "a", "")
    writes.get shouldBe 3
  }

  test("should write a line logged during a write") {
    var logger: Logger = null
    var logged         = false
    val clock          =
      () =>
        if logger != null && !logged then
          logged = true
          logger.info("inner")
        0L
    val lines =
      linesLoggedBy("reentrant", _.withClock(clock)) { (l, _) =>
        l.info("before")
        logger = l
        inThreads(1)(_ => l.info("outer"))
        l.info("after")
      }
    lines shouldBe Seq("before", "inner", "outer", "after")
  }

  test("should write the other lines of a group when a fatal error stops its writer") {
    val inWrite = CountDownLatch(1)
    val release = CountDownLatch(1)
    val calls   = AtomicInteger()
    val clock   =
      () =>
        calls.incrementAndGet() match
          case 2 =>
            inWrite.countDown()
            release.await(60, TimeUnit.SECONDS)
          case 3 =>
            throw StackOverflowError()
          case _ =>
        0L
    val lines =
      linesLoggedBy("fatal", _.withClock(clock)) { (logger, _) =>
        val first = start(logger.info("first"))
        inWrite.await(60, TimeUnit.SECONDS) shouldBe true
        val others = (1 to 3).map { i =>
          val t = start {
            try
              logger.info(s"other${i}")
            catch
              case _: StackOverflowError =>
          }
          val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60)
          while t.getState != Thread.State.WAITING && System.nanoTime() < deadline do
            Thread.sleep(1)
          t
        }
        release.countDown()
        join(first +: others)
      }
    // The failed writer's own line is lost, as in a write of one line
    lines.size shouldBe 3
    lines.distinct.size shouldBe 3
  }

end SharedAppendLogHandlerTest
