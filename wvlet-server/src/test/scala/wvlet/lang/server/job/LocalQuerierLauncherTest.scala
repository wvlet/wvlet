package wvlet.lang.server.job

import wvlet.lang.api.v1.job.TaskAttempt
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

class LocalQuerierLauncherTest extends UniTest:
  private val base = IOPath.of("target", "local-querier-launcher-test")
  FileSystem.createDirectoryIfNotExists(base)

  test("should tell why each querier ended, whatever bytes it printed") {
    // Prints a byte that isn't UTF-8, and its arguments, which name the job
    val command  = Seq("sh", "-c", "printf '\\377 ended: '; echo \"$@\"; exit 3", "querier")
    val dir      = FileSystem.createTempDirectory("pool", Some(base)).toString
    val pool     = LocalQuerierLauncher("p", LocalLauncherConfig(command, "me"), "http://none", dir)
    val attempts = Seq("a", "b").map(TaskAttempt(_, "1"))
    try
      attempts.foreach(a => pool.launch(QuerierLaunch(a, s"launch-${a.jobId}", "code", 60)))
      val deadline = System.currentTimeMillis() + 30000
      while pool.check(attempts).values.exists(_.alive > 0) && System.currentTimeMillis() < deadline
      do
        Thread.sleep(20)
      val found = pool.check(attempts)
      attempts.foreach { a =>
        val reason = found(a).ended(s"launch-${a.jobId}")
        reason shouldContain "exit code 3"
        reason shouldContain s"--attempt ${a.jobId}/1"
      }
    finally
      attempts.foreach(pool.stop(_, hasReported = true))
      pool.close()
  }

end LocalQuerierLauncherTest
