package wvlet.lang.cli

import wvlet.lang.api.WvletLangException
import wvlet.uni.io.IO
import wvlet.uni.test.UniTest

/**
  * L-Store databases through the CLI, and `wvlet catalog compact <database path>`, on the JVM,
  * Node.js, and Native
  */
class WvletCatalogCompactTest extends UniTest:

  private def runCli(args: String*): String =
    val out = java.io.ByteArrayOutputStream()
    Console.withOut(out) {
      WvletCli.launcher.execute(args.toArray)
    }
    out.toString

  private val tmpDir = IO.createTempDirectory(prefix = "cli-compact")

  override protected def afterAll: Unit = IO.deleteRecursively(tmpDir)

  private def newDatabase(): String = tmpDir.resolve(s"db-${System.nanoTime()}").path

  test("should write, read, and compact a database with queries") {
    val db = newDatabase()
    runCli(
      "run",
      s"create database '${db}' as d\n" +
        "from [[1, 'alpha'], [2, 'beta']] as t(id, name)\nsave to d.main.orders"
    )
    val out = runCli("run", s"import '${db}' as d\nfrom d.main.orders\nwhere id = 2\nselect name")
    out shouldContain "beta"
    out shouldNotContain "alpha"
    runCli("run", s"import '${db}' as d\ncall d.compact()") shouldContain "orders"
    runCli("run", s"import '${db}' as d\nfrom d.system.roots") shouldContain "orders"
  }

  test("should compact a database and print its root") {
    val db = newDatabase()
    runCli("run", s"create database '${db}' as d\nfrom [[1]] as t(id)\nsave to d.main.orders")
    val out = runCli("catalog", "compact", db)
    out shouldContain s"Compacted ${db} at version"
    out shouldContain "rewrote orders"
    out shouldContain "root_version"
    out shouldContain "live"
    runCli("catalog", "compact", db) shouldContain "no tables changed since the last root"
  }

  test("should report a folder that holds no database") {
    val e = intercept[WvletLangException] {
      runCli("catalog", "compact", newDatabase())
    }
    e.getMessage shouldContain "No L-Store database"
  }

end WvletCatalogCompactTest
