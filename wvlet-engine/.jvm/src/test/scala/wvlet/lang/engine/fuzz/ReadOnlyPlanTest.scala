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
package wvlet.lang.engine.fuzz

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.uni.test.UniTest

import java.nio.file.Path

class ReadOnlyPlanTest extends UniTest:
  private val filter = ReadOnlyPlan(Path.of("target/read-only-plan"))

  private def problemOf(text: String): Option[String] = problemOf(
    CompilationUnit.fromWvletString(text)
  )

  private def problemOfSql(text: String): Option[String] = problemOf(
    CompilationUnit.fromSqlString(text)
  )

  // A query that doesn't parse would prove nothing, so it fails the test
  private def problemOf(unit: CompilationUnit): Option[String] = filter.problemOf(
    ParserPhase.parseOnly(unit)
  )

  test("should let queries read and compute") {
    Seq(
      "from 'edge.parquet' where k > 1 group by s agg i.sum as x order by x limit 3",
      "from 'a/../edge.parquet' select upper(s) as u, s\"${k}!\" as v",
      "model m(x: int) = { from edge where k = x }\nfrom m(1)",
      "with a as { from edge } from a join edge on a.k = edge.k",
      "val x = 1\nselect x",
      "from edge where k in (from none select k)"
    ).map(q => q -> problemOf(q)).filter(_._2.nonEmpty) shouldBe Nil
    Seq(
      "select a.k, sum(i) over (order by l) from edge a left join none b on a.k = b.k",
      "with a as (select 1 as x) select * from a union all select k from edge",
      "select * from range(3) as t(x) where x in (select k from edge)"
    ).map(q => q -> problemOfSql(q)).filter(_._2.nonEmpty) shouldBe Nil
  }

  test("should refuse whatever writes, deletes, runs a program, or leaves the folder") {
    Seq(
      "from edge save to t",
      "from edge save to 'x.parquet'",
      "from edge append to t",
      "from edge delete",
      "from edge debug { save to 'x.csv' }",
      "flow f = { stage a = sh\"rm -rf x\" }",
      "flow f = { stage a = from edge }\nrun flow f",
      "import database 'md:x' as x",
      "use schema x",
      "execute sql\"drop table edge\"",
      "from sql\"select * from read_csv('http://example.com')\"",
      "select sql\"getenv('HOME')\" as x",
      "from 'https://example.com/a.parquet'",
      "from 's3://bucket/a.parquet'",
      "from 'md:x'",
      "from '/etc/passwd.csv'",
      "from '../secret.csv'",
      "from 'a/../../secret.csv'",
      "from '.'",
      "from 'spec'",
      "from '\\'",
      "from '\\etc\\passwd.csv'",
      "from 'a\\..\\..\\secret.csv'",
      "from '~/secret.csv'",
      "from '{../x,y}.parquet'",
      "model m in duckdb = { from edge }\nfrom m",
      "from edge where k in (from '/etc/hosts.csv')",
      "model m = { from '/etc/hosts.csv' }\nfrom m",
      "def f(x: int): int = native './f.sh'\nselect f(1)",
      "from edge at version 3"
    ).filter(q => problemOf(q).isEmpty) shouldBe Nil
    Seq(
      "create table t as select 1",
      "insert into t select * from edge",
      "delete from edge",
      "update edge set k = 1",
      "drop table edge",
      "merge into edge using none on edge.k = none.k when matched then delete",
      "alter table edge drop column k",
      "create view v as select 1"
    ).filter(q => problemOfSql(q).isEmpty) shouldBe Nil
  }

end ReadOnlyPlanTest
