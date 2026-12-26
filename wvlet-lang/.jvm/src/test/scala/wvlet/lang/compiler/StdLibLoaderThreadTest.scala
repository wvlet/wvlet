package wvlet.lang.compiler

import wvlet.lang.stdlib.StdLibNames
import wvlet.uni.test.UniTest

import java.util.concurrent.Callable
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors

/** Threads that run the plans of one compiler look up names at the same time */
class StdLibLoaderThreadTest extends UniTest:

  private val names = StdLibNames.namesOfFiles.flatMap(_._2.split(' ')).distinct

  private def compiled(whole: Boolean): (Compiler, Context) =
    val c = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
    if whole then
      c.loadWholeStdLib()
    val unit = CompilationUnit.fromWvletString("select 1 as a")
    c -> c.compileSingleUnit(unit).context.withCompilationUnit(unit)

  private def definitionsOf(name: String, ctx: Context): String =
    def describe(s: Symbol): String =
      s.symbolInfo match
        case t: TypeSymbolInfo =>
          s"${t} with ${t.members.map(m => s"${m.name}: ${m.symbolInfo.tpe}").sorted}"
        case other =>
          s"${other.name}: ${other.tpe}"
    List(Name.termName(name), Name.typeName(name))
      .flatMap(n => ctx.findAllSymbolsByName(n))
      .map(describe)
      .mkString("\n")
      // Generated names have a number that depends on what was compiled before
      .replaceAll("\\b_t\\d+", "_t")

  test("should give every thread the complete definitions") {
    val (_, whole) = compiled(whole = true)
    val expected   = names.map(n => n -> definitionsOf(n, whole)).toMap
    val threads    = 8
    val pool       = Executors.newFixedThreadPool(threads)
    try
      for round <- 0 until 20 do
        val (compiler, ctx) = compiled(whole = false)
        val start           = CountDownLatch(1)
        val tasks           = (0 until threads).map { i =>
          pool.submit(
            (
                () =>
                  start.await()
                  scala
                    .util
                    .Random(round * 100 + i)
                    .shuffle(names)
                    .filter(n => definitionsOf(n, ctx) != expected(n))
            ): Callable[List[String]]
          )
        }
        start.countDown()
        // The compiler goes on with other queries, which label symbols and mappings of their own
        for i <- 0 until 20 do
          val unit = CompilationUnit.fromWvletString(
            s"extend jobs_${i} as interval[long] = {\n  def interval_start = a\n  def interval_end = b\n}"
          )
          compiler.compileSingleUnit(unit)
        ctx.global.typeClassMappings.size shouldBe 20
        tasks.flatMap(_.get()).distinct shouldBe Nil
    finally pool.shutdownNow()
  }

end StdLibLoaderThreadTest
