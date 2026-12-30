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
package wvlet.lang.runner.connector

/**
  * Queries whose printed text has another form, which must return the same rows. PlanShape and
  * PrintedSql take these forms as equal
  */
object PrintedQueries:
  private val input = "(values (1, 2), (1, 3), (4, 5)) as t(a, b)"

  /** Trino reads only columns of the input in GROUP BY, so these run there only when printed */
  val groupedByName: List[String] = List(
    s"select a as x, sum(b) as s from ${input} group by x",
    s"select a + 1 as x, count(*) as n from ${input} group by x having sum(b) > 1",
    s"select A % 3 As X, max(b) as b from ${input} group by x"
  )

  /** Steps after a WITH query in parentheses, with rows in an order that shows what sorts them */
  val stepsAfterDefs: List[String] = List(
    s"(with u as (select a, b from ${input}) select b as x from u) order by x desc limit 2",
    s"((with u as (select a, b from ${input}) select b as x from u order by x limit 2) order by x desc) limit 1"
  )

  /**
    * Sorts that read the input and the WITH of the query in parentheses, which Trino hides. They
    * have no form in Wvlet
    */
  val stepsInDefs: List[String] = List(
    s"(with u as (select a, b from ${input}) select -b as b from u) order by b + 1",
    s"(with u as (select a, b from ${input}) select b as x from u) order by x * (select -max(a) from u)"
  )

  /** The same after a limit, where the key reads only the WITH */
  val stepsAfterLimit: List[String] = List(
    s"(with u as (select a, b from ${input}) select b as x from u limit 3) order by x * (select -max(a) from u)"
  )

end PrintedQueries
