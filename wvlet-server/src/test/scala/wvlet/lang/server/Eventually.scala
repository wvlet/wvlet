package wvlet.lang.server

import wvlet.uni.test.UniTest

/** Waits for what a server does on its own time */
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
    while found.isEmpty && System.nanoTime() < deadline do
      Thread.sleep(20)
      found = find
    found.getOrElse(fail(s"Timed out waiting for ${what}. ${details}".trim))

end Eventually
