package wvlet.lang.cli

import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

/**
  * `wvlet catalog compact <database path>`, shared by the JVM, npm, and Native CLIs. L-Store
  * databases are local folders, which only the JVM reads and writes today
  */
class WvletCatalogCompactTest extends UniTest:

  private def runCli(args: String*): String =
    val out = java.io.ByteArrayOutputStream()
    Console.withOut(out) {
      WvletCli.launcher.execute(args.toArray)
    }
    out.toString

  private def newDatabase(): String =
    s"target/cli-compact/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"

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
