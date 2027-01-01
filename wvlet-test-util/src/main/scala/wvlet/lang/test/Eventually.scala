package wvlet.lang.test

import wvlet.uni.test.UniTest

/** Waits for what another thread or process does on its own time */
trait Eventually extends UniTest:

  /**
    * Waits until `cond` holds, and fails the test when it doesn't in `seconds`
    *
    * @param details
    *   what helps to find the reason, such as the output of a process
    */
  protected def eventually(what: String, seconds: Int = 60, details: => String = "")(
      cond: => Boolean
  ): Unit = eventuallyFound(what, seconds, details)(Option.when(cond)(()))

  /** Waits until `find` finds something, and returns it */
  protected def eventuallyFound[A](what: String, seconds: Int = 60, details: => String = "")(
      find: => Option[A]
  ): A =
    val deadline = System.nanoTime() + seconds * 1000000000L
    var found    = find
    // Longer waits check less often, as a check may open a client whose threads outlive it
    var pause = 10L
    while found.isEmpty && System.nanoTime() < deadline do
      Thread.sleep(pause)
      pause = (pause * 2).min(100L)
      found = find
    found.getOrElse(fail(s"Timed out waiting for ${what}. ${details}".trim))

end Eventually
