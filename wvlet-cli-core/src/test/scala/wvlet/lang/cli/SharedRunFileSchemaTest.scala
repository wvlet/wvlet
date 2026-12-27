package wvlet.lang.cli

import wvlet.uni.io.IO
import wvlet.uni.test.UniTest

/**
  * `wvlet run -t wvlet` of the npm and Native `wvlet` types the columns of the Parquet files a
  * query reads, without DuckDB (Native CI has no libduckdb), so methods on them resolve
  */
class SharedRunFileSchemaTest extends UniTest:

  private def cli = WvletCli(WvletCliGlobalOption())

  private def newFolder(): String =
    val dir =
      s"target/shared-run-file-schema/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
    IO.createDirectoryIfNotExists(IO.path(dir))
    IO.currentDirectory.resolve(dir).posixPath

  private def run(dir: String, query: String): Unit = cli.run(
    WvletCliCompileOption(workFolder = dir, targetDBType = Some("wvlet")).withQuery(query),
    WvletCliRunOption()
  )

  private def methodsOf(path: String): String =
    s"""from '${path}'
       |where c.like('%spe%')
       |select d.extract('year') as y, p * 2 as p2, c.upper as u
       |test _.rows should be [[2024, 3.00, 'SPECIAL']]""".stripMargin

  private def saveTo(dir: String, path: String): Unit = run(
    dir,
    "from [['2024-03-05', '1.50', 'special']] as t(d, p, c)\n" +
      s"select d::date as d, p::decimal[15, 2] as p, c\nsave to '${path}'"
  )

  test("resolve methods on the date, decimal, and string columns of a Parquet file") {
    val dir = newFolder()
    saveTo(dir, s"${dir}/t.parquet")
    run(dir, methodsOf("t.parquet"))
    run(dir, methodsOf(s"${dir}/t.parquet"))
  }

  // DuckDB's schema inference doesn't describe folders, so this case needs the engine everywhere
  test("resolve methods on the columns of a folder of Parquet files") {
    val dir = newFolder()
    saveTo(dir, s"${dir}/tf/part-0.parquet")
    run(dir, methodsOf("tf"))
  }

end SharedRunFileSchemaTest
