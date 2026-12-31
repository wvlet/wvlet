package wvlet.lang.server

import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

object ProcessOutput:
  /** The exit code and the output of a process. Fails if it hasn't ended after a minute */
  def of(p: Process): (Int, String) =
    val out = CompletableFuture.supplyAsync(() => String(p.getInputStream.readAllBytes()))
    try
      val text = out.get(60, TimeUnit.SECONDS)
      p.waitFor(60, TimeUnit.SECONDS)
      (p.exitValue(), text)
    catch
      case e: TimeoutException =>
        // A child may hold the output open
        p.descendants().forEach(c => c.destroyForcibly())
        p.destroyForcibly()
        throw IllegalStateException(s"The process didn't end: ${p.info()}", e)
