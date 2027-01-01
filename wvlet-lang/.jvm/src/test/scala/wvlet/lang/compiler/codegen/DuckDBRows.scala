/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.compiler.codegen

import wvlet.lang.compiler.*
import wvlet.uni.test.UniTest

import java.sql.DriverManager
import scala.util.Using

/** Compiles queries to SQL, and reads the rows that an in-memory DuckDB returns for SQL */
trait DuckDBRows extends UniTest:
  // The driver isn't registered by itself in sbt's JVM, where these tests run
  Class.forName("org.duckdb.DuckDBDriver")
  private val duckdb = DriverManager.getConnection("jdbc:duckdb:")

  override def afterAll: Unit = duckdb.close()

  protected def execute(sql: String): Unit =
    Using.resource(duckdb.createStatement())(_.execute(sql))

  protected def rows(sql: String): List[List[String]] =
    Using.resource(duckdb.createStatement()) { st =>
      Using.resource(st.executeQuery(sql)) { rs =>
        val n = rs.getMetaData.getColumnCount
        Iterator
          .continually(rs.next())
          .takeWhile(identity)
          .map(_ => (1 to n).map(i => rs.getString(i)).toList)
          .toList
      }
    }

  protected def firstColumn(sql: String): List[String] = rows(sql).map(_.head)

  protected def fromSql(text: String, dbType: DBType = DBType.DuckDB): String = compile(
    "q.sql",
    text,
    dbType
  )

  protected def fromWv(text: String, dbType: DBType = DBType.DuckDB): String = compile(
    "q.wv",
    text,
    dbType
  )

  /** The SQL on one line, without its comments */
  protected def normalized(sql: String): String = sql
    .linesIterator
    .filterNot(_.startsWith("--"))
    .mkString(" ")
    .replaceAll("\\s+", " ")

  private def compile(name: String, text: String, dbType: DBType): String =
    val unit     = CompilationUnit(SourceFile.fromString(name, text))
    val compiler = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("target"), dbType = dbType)
    )
    val result = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    GenSQL.generateSQL(unit)(using result.context)

end DuckDBRows
