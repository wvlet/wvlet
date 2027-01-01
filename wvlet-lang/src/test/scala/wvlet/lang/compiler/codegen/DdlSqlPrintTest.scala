package wvlet.lang.compiler.codegen

import wvlet.lang.compiler.SqlPrinting
import wvlet.uni.test.UniTest

class DdlSqlPrintTest extends UniTest with SqlPrinting:

  test("should print rename schema as an alter schema statement") {
    val sql = printSQL("rename schema staging to archive")
    sql shouldContain "alter schema staging rename to archive"
  }

  test("should print rename table as an alter table statement") {
    val sql = printSQL("rename table users to customers")
    sql shouldContain "alter table users rename to customers"
  }

end DdlSqlPrintTest
