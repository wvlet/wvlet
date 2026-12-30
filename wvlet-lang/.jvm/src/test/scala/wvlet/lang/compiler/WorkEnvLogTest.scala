package wvlet.lang.compiler

import wvlet.uni.io.FileSystem
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

class WorkEnvLogTest extends UniTest:

  test("should log to the files of its own work folder, also after another one was opened") {
    val dirs = Seq("a", "b").map(n => FileSystem.createTempDirectory(s"work-env-log-${n}"))
    try
      val envs = dirs.map { dir =>
        // A .wv file keeps target/ in the folder
        FileSystem.writeString(dir / "q.wv", "select 1")
        WorkEnv(dir.path, LogLevel.INFO)
      }
      envs.foreach(_.info("opened"))
      envs.head.info("first")
      envs.head.errorLogger.error("first error")
      envs.last.info("last")
      envs.last.errorLogger.error("last error")

      def messages(file: String): Seq[String] =
        val words = Seq("opened", "first error", "last error", "first", "last")
        FileSystem.readString(file).linesIterator.flatMap(l => words.find(l.contains(_))).toSeq
      messages(envs.head.logFile) shouldBe Seq("opened", "first")
      messages(envs.last.logFile) shouldBe Seq("opened", "last")
      messages(envs.head.errorFile) shouldBe Seq("first error")
      messages(envs.last.errorFile) shouldBe Seq("last error")
    finally
      dirs.foreach(FileSystem.deleteRecursively(_))
  }

end WorkEnvLogTest
