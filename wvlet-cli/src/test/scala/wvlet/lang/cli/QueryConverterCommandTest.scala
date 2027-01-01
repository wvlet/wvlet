package wvlet.lang.cli

import wvlet.uni.test.UniTest
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.VirtualFile
import wvlet.uni.io.IO

class QueryConverterCommandTest extends UniTest:
  // TPC-H query paths
  private val tpchWvletQueryPath = "spec/tpch"
  private val tpchSQLQueryPath   = "spec/sql/tpc-h"

  // Helper method to get TPC-H query files
  private def getTpchQueryFiles(path: String, extension: String): Seq[VirtualFile] = SourceIO
    .listSourceFiles(path)
    .filter(f => f.name.matches(s"""q\\d+\\.${extension}"""))
    .sortBy(_.name)

  test("TPC-H query files exist") {
    val wvletFiles = SourceIO.listSourceFiles(tpchWvletQueryPath)
    val sqlFiles   = SourceIO.listSourceFiles(tpchSQLQueryPath)

    debug(s"Found ${wvletFiles.size} .wv files in ${tpchWvletQueryPath}")
    debug(s"Found ${sqlFiles.size} .sql files in ${tpchSQLQueryPath}")

    // Check that we have at least 22 files for TPC-H queries
    assert(wvletFiles.size >= 22, s"Expected at least 22 .wv files, but found ${wvletFiles.size}")
    assert(sqlFiles.size >= 22, s"Expected at least 22 .sql files, but found ${sqlFiles.size}")

    // Verify specific query files exist
    for i <- 1 to 22 do
      val queryName = s"q${i}"
      wvletFiles.exists(_.name == s"${queryName}.wv") shouldBe true
      sqlFiles.exists(_.name == s"${queryName}.sql") shouldBe true
  }

  test("compile command should convert a simple query") {
    val inputQuery = "from users select name, age where age > 20"
    val out        = captureStdout {
      WvletMain.main(s"""compile "$inputQuery" """)
    }

    debug("--- Input Wvlet Query ---")
    debug(inputQuery)
    debug("--- Actual Generated SQL ---")
    debug(out.trim)

    out shouldContain "select"
    out shouldContain "from users"
    out shouldContain "where age > 20"
  }

  test("compile command should convert TPC-H queries") {
    getTpchQueryFiles(tpchWvletQueryPath, "wv").foreach { wvFile =>
      test(s"compile converts ${wvFile.name}") {
        val out = captureStdout {
          WvletMain.main(s"""compile -t trino -w ${tpchWvletQueryPath} -f ${wvFile.name}""")
        }
        debug(out)
        out.toLowerCase shouldContain "select"
        val reference = s"${tpchSQLQueryPath}/${wvFile.name.stripSuffix(".wv")}.sql"
        tablesIn(out) shouldBe tablesIn(IO.readString(IO.path(reference)))
      }
    }
  }

  test("compile command should apply database-specific SQL dialect") {
    val out = captureStdout {
      WvletMain.main("""compile -t duckdb "from users select *" """)
    }
    out.toLowerCase shouldContain "select *"
    out.toLowerCase shouldContain "from users"
  }

  test("to_wvlet command should convert a simple query") {
    val sqlQuery = "SELECT name, age FROM users WHERE age > 20"
    val out      = captureStdout {
      WvletMain.main(s"""to_wvlet "$sqlQuery" """)
    }

    // Basic verification
    out.toLowerCase shouldContain "from users"
    out.toLowerCase shouldContain "select name, age"
    out.toLowerCase shouldContain "where age > 20"
  }

  test("to_wvlet command should convert SQL to wvlet") {
    getTpchQueryFiles(tpchSQLQueryPath, "sql").foreach { sqlFile =>
      test(s"to_wvlet converts ${sqlFile.name}") {
        val out = captureStdout {
          WvletMain.main(s"""to_wvlet -t trino -w ${tpchSQLQueryPath} -f ${sqlFile.name}""")
        }
        debug(out)
        out.toLowerCase shouldContain "from"
        // The output is Wvlet: it compiles to SQL again, over the same tables
        val dir = IO.createTempDirectory(prefix = "to-wvlet-test").path
        IO.writeString(IO.path(dir, "query.wv"), out)
        val sql = captureStdout {
          WvletMain.main(Array("compile", "-t", "trino", "-w", dir, "-f", "query.wv"))
        }
        tablesIn(sql) shouldBe tablesIn(IO.readString(IO.path(sqlFile.path)))
      }
    }
  }

  private def tablesIn(query: String): Set[String] = tpchTables.filter(t =>
    s"\\b${t}\\b".r.findFirstIn(query.toLowerCase).isDefined
  )

  private lazy val tpchTables = Set(
    "customer",
    "lineitem",
    "nation",
    "orders",
    "part",
    "partsupp",
    "region",
    "supplier"
  )

end QueryConverterCommandTest
