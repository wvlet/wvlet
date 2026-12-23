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

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv

/** SQL queries with a WITH clause where Hive doesn't take one */
object HiveCTEs:
  private val t = "(select 1 as id union all select 2 union all select 3) t"

  val queries: List[String] = List(
    s"select id from ${t} where id in (with a as (select 1 as y) select y from a)",
    s"select id from ${t} where id not in (with a as (select 1 as y) select a.y from a)",
    s"select id from ${t} where exists (with a as (select 3 as y) select a.y from a where a.y > 1)",
    "select * from (with a as (select 1 as y) select * from a) s",
    // A CTE inside another one, and one that reads the CTE before it
    "with b as (with a as (select 1 as y) select y + 1 as y from a) select y from b",
    "with a as (select 1 as y), b as (select y + 1 as y from a) select a.y, b.y as z from a, b",
    // The same name in two places
    s"with a as (select 2 as y) select id from ${t} where id in (with a as (select 3 as y) select a.y from a) or id in (select a.y from a)",
    "select * from (with a as (select 1 as y) select a.y from a) s union all select * from (with a as (select 2 as y) select a.y from a) s",
    // An inner CTE that reads the outer one of its name
    "with a as (select 1 as y) select * from (with a as (select y + 5 as y from a) select a.y from a) s",
    "with a as (select 1 as y), a_1 as (select 7 as y) select s.y, a_1.y as z from (with a as (select 2 as y) select a.y from a) s, a_1",
    s"with a as (select 1 as y) select id from ${t} where id in (with b as (select y + 1 as y from a) select b.y from b join a on b.y > a.y)",
    // The table `people` has the name of a CTE
    "select id from people where id in (with people as (select 1 as y) select people.y from people)",
    "select id from people where id in (with people as (select id + 1 as id from people) select id from people)"
  )

  val inserts: List[String] = List(
    "insert into z with a as (select 1 as y) select * from a",
    "insert into z (y) select * from (with a as (select 1 as y) select * from a) s"
  )

  def hiveSQL(sql: String): String = generate(CompilationUnit.fromSqlString(sql))

  def generate(unit: CompilationUnit): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.Hive))
    val result   = compiler.compileSingleUnit(unit)
    val ctx      = result.context.withCompilationUnit(unit).newContext(Symbol.NoSymbol)
    GenSQL.generateSQL(unit)(using ctx)

end HiveCTEs
