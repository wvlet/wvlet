package wvlet.lang.compiler.lsp

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.typer.Typer
import wvlet.uni.log.Logger
import wvlet.uni.test.UniTest

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.logging.Handler
import java.util.logging.LogRecord

import scala.jdk.CollectionConverters.*

class EditorDiagnosticsLogTest extends UniTest:

  test("should not log the typing errors of a text being edited"):
    val text     = "from [[1]] as t(id)\nwhere a_name_only_here = 1"
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv(path = ".")))
    val messages = ConcurrentLinkedQueue[String]()
    val handler  =
      new Handler:
        override def publish(r: LogRecord): Unit = messages.add(r.getMessage)
        override def flush(): Unit               = ()
        override def close(): Unit               = ()
    val logger   = Logger(Typer.getClass.getName.stripSuffix("$"))
    def isLogged = messages.asScala.exists(_.contains("a_name_only_here"))
    logger.addHandler(handler)
    try
      CompletionProvider.complete(text, text.length, compiler)
      isLogged shouldBe false
      // The same text is logged when it is compiled to run
      compiler.compileSingleUnit(CompilationUnit.fromWvletString(text))
      isLogged shouldBe true
    finally
      logger.clearHandlers

end EditorDiagnosticsLogTest
