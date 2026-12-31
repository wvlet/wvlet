package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.lstore.DatabaseStoreOptions
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.TextIndexes
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.io.IO
import wvlet.uni.io.IOPath
import wvlet.uni.io.ListOptions
import wvlet.uni.test.UniTest

/**
  * L-Store databases through the CLI, and `wvlet catalog compact-catalog|check <database path>`, on
  * the JVM, Node.js, and Native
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
    runCli("run", s"import '${db}' as d\ncall d.compact_catalog()") shouldContain "orders"
    runCli("run", s"import '${db}' as d\nfrom d.system.roots") shouldContain "orders"
  }

  test("should compact a database and print its root") {
    val db = newDatabase()
    runCli("run", s"create database '${db}' as d\nfrom [[1]] as t(id)\nsave to d.main.orders")
    val out = runCli("catalog", "compact-catalog", db)
    out shouldContain s"Compacted ${db} at version"
    out shouldContain "rewrote orders"
    out shouldContain "root_version"
    out shouldContain "live"
    runCli("catalog", "compact-catalog", db) shouldContain "no tables changed since the last root"
  }

  test("should rewrite a table's small files and print files before and after") {
    val db = newDatabase()
    runCli("run", s"create database '${db}' as d\nfrom [[1]] as t(id)\nsave to d.main.orders")
    runCli("run", s"import '${db}' as d\nfrom [[2]] as t(id)\nappend to d.main.orders")
    val out = runCli("catalog", "rewrite-files", db, "orders")
    out shouldContain s"Rewrote orders in ${db}"
    out shouldContain "files_before"
    runCli("catalog", "rewrite-files", db) shouldContain "has no small files to rewrite"
  }

  test("should build the text index of the files it merges") {
    val db                     = newDatabase()
    def run(q: String): String = runCli("run", s"import '${db}' as d\n${q}")
    def append(): Unit         = Seq("a", "b").foreach { t =>
      run(s"from [[2, 'again']] as t(id, title)\nappend to d.main.${t}")
    }
    def checkIndexed(table: String): Unit =
      val w = new LogWarehouse(db, LogWarehouse.open(db))
      val b = w.buildIndex(TextIndexes, table)
      (table, b.files, b.built) shouldBe (table, 1, 0)
    runCli("run", s"create database '${db}' as d")
    Seq("a", "b").foreach { t =>
      run(s"from [[1, 'hello']] as t(id, title)\nsave to d.main.${t}")
      run(s"call d.create_text_index('${t}', columns: 'title')")
    }
    append()
    runCli("catalog", "rewrite-files", db, "a") shouldContain "Rewrote a in"
    checkIndexed("a")
    append()
    runCli("catalog", "rewrite-files", db) shouldContain "Rewrote a, b in"
    checkIndexed("a")
    checkIndexed("b")
  }

  test("should export a table as Iceberg, at its latest or a given version") {
    val db = newDatabase()
    runCli("run", s"create database '${db}' as d\nfrom [[1]] as t(id)\nsave to d.main.orders")
    runCli("run", s"import '${db}' as d\nfrom [[2]] as t(id)\nappend to d.main.orders")
    val out = runCli("catalog", "export-iceberg", db, "orders")
    out shouldContain "Exported orders at version 2"
    out shouldContain "(2 files, 2 rows)"
    out shouldContain "iceberg_scan("
    runCli("catalog", "export-iceberg", db, "orders", "--at", "1") shouldContain
      "Exported orders at version 1"
    runCli("run", "--format", "csv", s"from '${db}/iceberg/orders'").trim shouldBe "id\n1"
  }

  test("should open an s3:// database with --profile, and refuse it for a local folder") {
    LogDatabases.setStore("s3://cli-profile", MemoryObjectStore())
    val db = "s3://cli-profile/warehouse/prod"
    LogWarehouse.create(db, DatabaseStoreOptions.default.withProfile("analytics"))
    runCli("catalog", "check", "--aws-profile", "analytics", db) shouldContain "OK"
    runCli("catalog", "expire", db, "--aws-profile", "analytics") shouldContain s"Expired ${db}"
    val local = newDatabase()
    runCli("run", s"create database '${local}' as d\nfrom [[1]] as t(id)\nsave to d.main.orders")
    val e = intercept[WvletLangException] {
      WvletCatalogCompactCommand.compact(local, WvletCatalogCompactCommand.options(Some("p")))
    }
    e.getMessage shouldContain "takes no store options"
  }

  test("should check a database, and fail when a data file is truncated") {
    val db = newDatabase()
    runCli("run", s"create database '${db}' as d\nfrom [[1]] as t(id)\nsave to d.main.orders")
    runCli("catalog", "compact-catalog", db)
    val out = runCli("catalog", "check", db)
    out shouldContain s"Checked ${db}: log records 1, data files 1, partition sets 0, roots 1"
    out shouldContain "branch main: version 1, state hash"
    out shouldContain "OK"
    val file =
      IO.list(IOPath.parse(s"${db}/data"), ListOptions.default.withRecursive(true))
        .find(_.path.endsWith(".parquet"))
        .get
    val bytes = IO.readBytes(file)
    IO.writeBytes(file, bytes.take(bytes.length / 2))
    val e = intercept[WvletLangException](runCli("catalog", "check", db))
    e.statusCode shouldBe StatusCode.CORRUPTED_DATA_FILE
    e.getMessage shouldContain "failed its check with 1 issue"
  }

  test("should report a damaged log record instead of failing to open the database") {
    val db = newDatabase()
    runCli("run", s"create database '${db}' as d\nfrom [[1]] as t(id)\nsave to d.main.orders")
    val log =
      IO.list(IOPath.parse(s"${db}/log"))
        .find(p => p.fileName.nonEmpty && p.fileName.forall(_.isDigit))
        .get
    IO.writeBytes(log, Array[Byte](1, 2, 3, 4, 5, 6, 7, 8, 9))
    val out = java.io.ByteArrayOutputStream()
    val e   = intercept[WvletLangException] {
      Console.withOut(out)(WvletCli.launcher.execute(Array("catalog", "check", db)))
    }
    e.statusCode shouldBe StatusCode.CORRUPTED_LOG_RECORD
    out.toString shouldContain "Corrupted log record"
  }

  test("should expire a database's old versions and print what it deleted") {
    val db = newDatabase()
    runCli("run", s"create database '${db}' as d\nfrom [[1]] as t(id)\nsave to d.main.orders")
    runCli("run", s"import '${db}' as d\nfrom [[2]] as t(id)\nsave to d.main.orders")
    runCli("run", s"import '${db}' as d\ncall d.set_retention(days: 0, versions: 1)")
    val out = runCli("catalog", "expire", db)
    out shouldContain s"Expired ${db} (keeping 0 days, 1 versions)"
    out shouldContain "the oldest readable version is 2"
    out shouldContain "deleted 1 files"
    out shouldContain "orders"
    runCli("catalog", "expire", db) shouldContain "deleted 0 files"
  }

  test("should remove a database's garbage older than the grace period") {
    val db = newDatabase()
    runCli("run", s"create database '${db}' as d\nfrom [[1]] as t(id)\nsave to d.main.orders")
    val out = runCli("catalog", "remove-orphans", db)
    out shouldContain s"Removed the garbage of ${db}: deleted 0 orphan files (0 bytes)"
    out shouldContain "discarded 0 stale staged changesets, and removed 0 dropped branches"
  }

  test("should report a folder that holds no database") {
    val e = intercept[WvletLangException] {
      runCli("catalog", "compact-catalog", newDatabase())
    }
    e.getMessage shouldContain "No L-Store database"
  }

end WvletCatalogCompactTest
