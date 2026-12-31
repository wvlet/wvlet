package wvlet.lang.cli

import wvlet.lang.cli.terminal.HeadlessTerminal
import wvlet.uni.rx.Cancelable
import wvlet.uni.test.UniTest

import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicBoolean

class ThreadQueriesTest extends UniTest:

  test("should start a query only after a cancelled one that ignores the interrupt ended"):
    val started = CountDownLatch(1)
    val release = CountDownLatch(1)
    val ended   = AtomicBoolean(false)
    @volatile
    var pressCtrlC: () => Unit = () => ()
    val terminal               =
      new HeadlessTerminal():
        override def onInterrupt(handler: () => Unit): Cancelable =
          pressCtrlC = handler
          Cancelable.empty
    val queries = ThreadQueries()
    try
      val user = Thread(() =>
        started.await()
        pressCtrlC()
      )
      user.start()
      val cancelled =
        queries.run(terminal) {
          started.countDown()
          var isReleased = false
          while !isReleased do
            try
              release.await()
              isReleased = true
            catch
              case _: InterruptedException =>
          ended.set(true)
        }
      cancelled shouldBe None
      ended.get() shouldBe false
      Thread(() =>
        Thread.sleep(100)
        release.countDown()
      ).start()
      queries.run(terminal)(ended.get()) shouldBe Some(true)
    finally
      release.countDown()
      queries.close()

end ThreadQueriesTest
