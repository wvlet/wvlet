package wvlet.lang.compiler.codegen

import wvlet.lang.model.plan.DDL
import wvlet.lang.model.plan.PackageDef
import wvlet.uni.test.UniTest
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.compiler.parser.SqlParser
import wvlet.lang.compiler.parser.WvletParser

class HiveSqlGeneratorTest extends UniTest:

  private def generateSQL(wvlet: String): String =
    val unit      = CompilationUnit.fromWvletString(wvlet)
    val plan      = WvletParser(unit).parse()
    val generator = SqlGenerator(CodeFormatterConfig(sqlDBType = DBType.Hive))
    generator.print(plan)

  private def printSQL(sql: String, dbType: DBType = DBType.Hive): String =
    val plan = SqlParser(CompilationUnit.fromSqlString(sql)).parse()
    SqlGenerator(CodeFormatterConfig(sqlDBType = dbType)).print(plan).replaceAll("\\s+", " ")

  test("should read and print types in angle brackets") {
    for t <- Seq(
        "struct<a:int>",
        "array<decimal(10,2)>",
        "map<string,struct<a:array<int>,b:struct<c:date>>>",
        "array<array<varchar(10)>>",
        "array<struct<`timestamp`:timestamp,kind:string,`properties`:map<string,string>>>",
        "struct<`a b`:double>"
      )
    do
      printSQL(s"select cast(x as ${t}) as y from t")
        .replace("bigint", "int")
        .replace("( ", "(")
        .replace(" )", ")") shouldContain s"cast(x as ${t})"
    // Words of Hive are names of fields too
    printSQL("select cast(x as struct<timestamp:int>) as y from t") shouldContain
      "struct<`timestamp`:"
    printSQL("select cast(x as array<struct<a:int>>) as y from t", DBType.Trino) shouldContain
      "array(row(a "
    printSQL("select cast(x as struct<a:double precision>) as y from t") shouldContain
      "struct<a:double>"
    printSQL(
      "select cast(x as struct<a:timestamp with time zone[], b:array<int[3]>>) as y from t",
      DBType.DuckDB
    ).toLowerCase shouldContain "struct(a timestamp with time zone[], b int[3][])"
  }

  test("should refuse rollup and cube inside grouping sets") {
    for g <- Seq("rollup(a, b)", "cube (a, b)", "grouping sets (a)") do
      val e = intercept[WvletLangException](
        printSQL(s"select count(*) from t group by grouping sets (${g}, c)")
      )
      (g, e.statusCode) shouldBe (g, StatusCode.SYNTAX_ERROR)
  }

  test("should refuse a type in angle brackets that isn't one") {
    for t <- Seq(
        "array<a:int>",
        "map<k:string,v:int>",
        "struct<int>",
        "struct<a:>",
        "struct<a:1>",
        "array<select>",
        "struct<a:int b:int>",
        "array<int"
      )
    do
      val e = intercept[WvletLangException](printSQL(s"select cast(x as ${t}) as y from t"))
      (t, e.statusCode) shouldBe (t, StatusCode.SYNTAX_ERROR)
  }

  test("should print set operands that need grouping as derived tables") {
    val q = "select a from t except (select b from u union all select c from v)"
    printSQL(q) shouldContain
      "except select * from (select b from u union all select c from v) as t"
    printSQL("(select a from t limit 1) union all select b from u") shouldContain
      "select * from (select a from t limit 1) as t union all"
    // Other engines read operands in parentheses
    printSQL(q, DBType.Trino) shouldContain "except (select b from u union all select c from v)"
  }

  test("should print a WITH operand as a derived table for every engine") {
    for t <- Seq(DBType.Trino, DBType.DuckDB, DBType.Snowflake) do
      printSQL(
        "select 2 as x union all (with a as (select 1 as x) select x from a)",
        t
      ) shouldContain "union all select * from (with a as"
      printSQL(
        "(with a as (select 1 as x) select x from a order by x limit 1) union all select 2",
        t
      ) shouldContain "select * from (with a as"
  }

  private def flowSQL(wvlet: String): String = generateSQL(wvlet).replaceAll("\\s+", " ")

  test("should name every subquery of FROM once") {
    val nested = flowSQL("from t limit 3 where x > 1")
    nested shouldContain "( select * from t limit 3 ) as wv_query where"
    val twice = flowSQL("from t limit 3 where x > 1 limit 2 where x > 2")
    twice shouldContain ") as wv_query2 where"
    // Hive rejects `((select ...)) as t`
    flowSQL("from { from t concat { from u } } where x > 1") shouldContain
      "from ( select * from t union all select * from u ) as wv_query where"
    Seq(nested, twice).foreach(_.contains("( (") shouldBe false)
    // The name that is there stays the only one
    flowSQL("from { from t limit 3 } as a join b on a.x = b.x") shouldNotContain "wv_query"
    // Other engines need no name
    printSQL("select * from (select a from t limit 1) where a > 1", DBType.Trino) shouldNotContain
      "wv_query"
  }

  test("should print arrays and structs as Hive's functions") {
    flowSQL("select [1, 2] as a, {i: 1, s: 'x'} as b") shouldBe
      "select array(1, 2) as a, named_struct('i', 1, 's', 'x') as b"
  }

  test("should leave out a repeated sort key, whose last direction Hive takes") {
    compiledSQL(
      "from t select row_number() over (partition by g order by v, g, v desc) as r"
    ) shouldContain "order by v, g)"
    compiledSQL("from t select a, b order by a desc, b, a") shouldContain
      "order by a desc nulls last, b"
    printSQL("select a from t order by a, a desc", DBType.Trino) shouldContain "a, a desc"
  }

  test("should leave the catalog out of every table name") {
    Seq(
      "select a from c.s.t",
      "create table c.s.t(a int)",
      "create table c.s.t as select 1 as a",
      "create view c.s.t as select 1 as a",
      "drop table c.s.t",
      "drop view c.s.t",
      "insert into c.s.t select 1 as a",
      "delete from c.s.t where a = 1",
      "update c.s.t set a = 1"
    ).foreach { sql =>
      val hive = printSQL(sql)
      hive shouldContain "s.t"
      hive shouldNotContain "c.s"
      printSQL(sql, DBType.Trino) shouldContain "c.s.t"
    }
    printSQL("create schema c.s") shouldContain "schema s"
    printSQL("create schema c.s") shouldNotContain "c.s"
    DBType.Hive.tableName("c.s.t") shouldBe "s.t"
    DBType.Trino.tableName("c.s.t") shouldBe "c.s.t"
  }

  test("should name a raw SQL query that is joined") {
    flowSQL("from sql\"select id from a\" join b on id = b_id") shouldContain
      "from ( select id from a ) as wv_query join b"
  }

  private def compiledSQL(wvlet: String, dbType: DBType = DBType.Hive): String =
    val unit   = CompilationUnit.fromWvletString(wvlet)
    val result = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
      .compileSingleUnit(unit)
    GenSQL.generateSQL(unit)(using result.context).replaceAll("\\s+", " ")

  test("should not drop the table whose columns its replacement copies") {
    def trino(sql: String): String =
      val unit   = CompilationUnit.fromSqlString(sql)
      val result = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.Trino))
        .compileSingleUnit(unit)
      unit.resolvedPlan match
        case PackageDef(_, List(ddl: DDL), _, _) =>
          GenSQL.generateDDLSQL(ddl, result.context).mkString(";")
        case other =>
          fail(s"Not a DDL statement: ${other}")
    trino("create or replace table t (like u, b int)") shouldContain "drop table if exists t"
    intercept[WvletLangException](trino("create or replace table t (like t, b int)"))
      .statusCode shouldBe StatusCode.NOT_IMPLEMENTED
  }

  test("should keep the meaning of SQL that is converted to Wvlet") {
    def converted(sql: String, dbType: DBType): String = WvletGenerator(
      CodeFormatterConfig(sqlDBType = dbType),
      fromSQL = true
    ).print(ParserPhase.parseOnly(CompilationUnit.fromSqlString(sql)))
    val zeroBased = List(DBType.Hive, DBType.Snowflake)
    for db <- zeroBased do
      val arrays = converted(
        "select a[0] as x, a[i + 1] as y, m['k'] as z from (select array(1, 2) as a, 1 as i, " +
          "map('k', 1) as m) s",
        db
      )
      arrays shouldContain "m['k'] as z"
      val sql = compiledSQL(arrays, db)
      sql shouldContain "a[0] as x"
      sql shouldContain "a[i + 1] as y"
      compiledSQL(
        converted("select a from t where s rlike 'x' and s not rlike 'y'", db),
        db
      ) shouldContain "(s rlike 'x') and (s not rlike 'y')"
      val sorted = converted("select a from t order by a desc, b", db)
      sorted shouldContain "a desc nulls first"
      sorted shouldNotContain "b nulls"
      compiledSQL(sorted, db).toLowerCase shouldContain "a desc nulls first"
    val duckdb = converted(
      "select a[1] as x from t where s rlike 'x' order by a desc",
      DBType.DuckDB
    )
    duckdb shouldContain "a[1]"
    duckdb shouldContain "regexp_matches(s, 'x')"
    duckdb shouldNotContain "nulls"
  }

  test("should count the elements of an array from 1") {
    val sql = compiledSQL(
      "from [[[10, 20], 2]] as t(a, i) select a[1] as x, a[i] as y, a[i + 1] as z"
    )
    sql shouldContain "a[0] as x"
    sql shouldContain "a[i - 1] as y"
    sql shouldContain "a[i + 1 - 1] as z"
    // The key of a map stays as it is
    compiledSQL("select map {1: 'x'} as m select m[1] as x") shouldContain "m[1]"
    // It may be an array or a map
    intercept[WvletLangException](compiledSQL("from missing_t select a[1] as x"))
      .statusCode shouldBe StatusCode.NOT_IMPLEMENTED
  }

  test("should print case for if where the database has no such function") {
    val query = "from [[1]] as t(x) select if x > 0 then 'a' else 'b' as y"
    for dbType <- Seq(DBType.Snowflake, DBType.PostgreSQL) do
      compiledSQL(query, dbType) shouldContain "case when x > 0 then 'a' else 'b' end as y"
    compiledSQL(query, DBType.DuckDB) shouldContain "if(x > 0, 'a', 'b') as y"
  }

  test("should count the elements of an array from 1 in Snowflake too, and keep keys") {
    def sql(wvlet: String) = compiledSQL(wvlet, DBType.Snowflake)
    val arrays             = sql("from [[[10, 20], 2]] as t(a, i) select a[1] as x, a[i] as y")
    arrays shouldContain "a[0] as x"
    arrays shouldContain "a[i - 1] as y"
    // The catalog gives an array without the type of its elements
    val events = sql("""table events = {
        |  tags: array
        |  info: variant
        |  doc: json
        |  attrs: object
        |  k: string
        |}
        |from events
        |select tags[1] as a, info[1] as b, info['k'] as c, doc[1] as d, info['k'][1] as e,
        |  tags[1][2] as f, attrs[k] as g, tags.reverse[1] as h""".stripMargin)
    events shouldContain "tags[0] as a"
    events shouldContain "info[1] as b"
    events shouldContain "info['k'] as c"
    events shouldContain "doc[1] as d"
    events shouldContain "info['k'][1] as e"
    events shouldContain "tags[0][2] as f"
    events shouldContain "attrs[k] as g"
    events shouldContain "[0] as h"
    intercept[WvletLangException](sql("from missing_t select a[1] as x")).getMessage shouldContain
      "unknown type"
    val unit   = CompilationUnit.fromSqlString("select a[1] as x from t")
    val result = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.Snowflake))
      .compileSingleUnit(unit)
    GenSQL.generateSQL(unit)(using result.context) shouldContain "a[1] as x"
  }

  test("should keep the array indexes and the order of NULLs of SQL written for Hive") {
    val unit = CompilationUnit.fromSqlString(
      "select a[0] as x, b[1] as y from (select array(1, 2) as a, c as b from t) s order by x desc"
    )
    val result = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.Hive))
      .compileSingleUnit(unit)
    val sql = GenSQL.generateSQL(unit)(using result.context).replaceAll("\\s+", " ")
    sql shouldContain "a[0] as x"
    sql shouldContain "b[1] as y"
    sql.contains("nulls last") shouldBe false
  }

  test("should put NULLs last in a descending order, as other engines do") {
    compiledSQL("from t order by a desc, b") shouldContain "order by a desc nulls last, b"
    compiledSQL("from t order by a desc nulls first") shouldContain "order by a desc nulls first"
    compiledSQL("from t select row_number() over (order by a desc) as r") shouldContain
      "order by a desc nulls last"
  }

  test("should use the sample variance and pick the row of min_by without NULLs") {
    val sql = compiledSQL("from [[1, 2]] as t(x, y) agg x.variance as v, x.min_by(y) as m")
    sql shouldContain "var_samp(x)"
    sql shouldContain "min(case when (y) is not null and x is not null then struct(y, x) end).col2"
  }

  test("should compare with the rows of a query, not with its single value") {
    val flow =
      """from [[1], [2]] as t(x)
        |where x.not_in(from [[2]] as u(y) select y) and x.in(from [[1]] as u(y) select y)"""
        .stripMargin
    Seq(DBType.Hive, DBType.Trino).foreach { db =>
      val sql = compiledSQL(flow, db)
      sql shouldContain "x not in (select y from"
      sql shouldContain "x in (select y from"
    }
    compiledSQL("from [[1]] as t(x) where x.in(1, 2)") shouldContain "x in (1, 2)"
  }

  test("should write out a group key that the select list names") {
    val flow = "from [[1, 2]] as t(x, y) group by k select k = x, total = y.sum"
    Seq(DBType.Hive, DBType.Trino).foreach { db =>
      compiledSQL(flow, db) shouldContain "group by x"
    }
    compiledSQL(flow, DBType.DuckDB) shouldContain "group by k"
    // A column of the input comes before a name of the select list
    compiledSQL("from [[1, 2]] as t(x, y) group by y select y = x.max") shouldContain "group by y"
  }

  test("should not lend the functions of Hive to another engine") {
    val flow = "from [[1.0e0]] as t(x) select x.is_infinite as i"
    compiledSQL(flow) shouldContain "'-Infinity'"
    compiledSQL(flow, DBType.Snowflake) shouldNotContain "Infinity"
  }

  test("should quote names that start with an underscore") {
    flowSQL("from t select _a as __b") shouldContain "`_a` as `__b`"
    DBType.Hive.qualifiedName("s._t") shouldBe "s.`_t`"
    DBType.DuckDB.qualifiedName("s._t") shouldBe "s._t"
  }

  test("should print the format and the properties of a table as Hive's clauses") {
    val sql = printSQL("create table t with (format = 'ORC', owner = 'me') as select 1 as a")
    sql shouldContain "stored as orc tblproperties ('owner' = 'me')"
    intercept[WvletLangException](
      printSQL("create table t with (format = 'orc x') as select 1 as a")
    ).statusCode shouldBe StatusCode.NOT_IMPLEMENTED
    // Hive would keep it as a property and write no partitions
    intercept[WvletLangException](
      printSQL("create table t with (partition_by = 'dt') as select 1 as a")
    ).statusCode shouldBe StatusCode.NOT_IMPLEMENTED
  }

  test("should print nested set operations for Hive without operands in parentheses") {
    printSQL("select * from (select a from t union all select b from u) x") shouldContain
      "( select a from t union all select b from u )"
    printSQL(
      "select * from (select a from t except (select b from u union all select c from v)) x"
    ) shouldContain
      "select a from t except select * from (select b from u union all select c from v) as t )"
  }

  test("should print the operands of concat for Hive without parentheses") {
    generateSQL("from a concat { from b limit 1 }").replaceAll("\\s+", " ") shouldContain
      "union all select * from (select * from b limit 1) as t"
    generateSQL("from a concat { from b }").replaceAll("\\s+", " ") shouldContain
      "union all select * from b"
  }

  test("should print a chain of set operations without derived tables") {
    printSQL("select a from t union all select b from u union all select c from v") shouldBe
      "select a from t union all select b from u union all select c from v"
  }

  test("array constructor syntax") {
    val sql = generateSQL("select [1, 2, 3] as arr")
    sql shouldContain "array(1, 2, 3)"
  }

  test("struct syntax for Hive") {
    generateSQL("select {a: 1, b: 2} as s") shouldContain "named_struct('a', 1, 'b', 2)"
  }

  test("VALUES without parentheses") {
    val unit = CompilationUnit.fromSqlString("insert into t values (1, 'a'), (2, 'b')")
    val plan = SqlParser(unit).parse()
    val sql  = SqlGenerator(CodeFormatterConfig(sqlDBType = DBType.Hive)).print(plan)
    debug(s"Generated SQL: $sql")
    // Hive doesn't require parentheses around VALUES
    sql shouldContain "values"
    sql shouldNotContain "(values"
  }

  test("should name the columns of a table value with Hive's table function") {
    printSQL("select * from (values (1, 10)) as t(id, x)") shouldContain
      "from table(values (1, 10)) as t(id, x)"
    printSQL("select * from (values (1, 10)) as t") shouldContain "from (values (1, 10)) as t"
    printSQL("select * from (values (1, 10))") shouldContain "from (values (1, 10)) as wv_values"
    printSQL("select * from (values (1)) cross join (values (2))") shouldContain
      "(values (2)) as wv_values2"
    printSQL("select * from (values 1, 2) as t(id)") shouldContain
      "from table(values (1), (2)) as t(id)"
    generateSQL("from [[1, 10]] as t(id, x)").replaceAll("\\s+", " ") shouldContain
      "from table(values (1, 10)) as t(id, x)"
    printSQL("select * from (values (1, 10)) as t(id, x)", DBType.DuckDB) shouldContain
      "from (values (1, 10)) as t(id, x)"
  }

  test("should quote identifiers with backquotes for Hive") {
    printSQL("select a as \"order count\" from t") shouldBe "select a as `order count` from t"
    printSQL("select \"a`b\" from \"my table\" as \"x y\"") shouldBe
      "select `a``b` from `my table` as `x y`"
    printSQL("select a as \"order count\" from t", DBType.Trino) shouldBe
      "select a as \"order count\" from t"
    generateSQL("from t select a as `order count`") shouldContain "as `order count`"
    printSQL(
      "select * from (select 1 as \"a b\") as t natural join (select 1 as \"a b\") as u"
    ) shouldContain "using (`a b`)"
  }

  test("should quote identifiers with backquotes and escapes for BigQuery") {
    printSQL("select a as \"order count\", \"order\" from t", DBType.BigQuery) shouldBe
      "select a as `order count`, `order` from t"
    printSQL("select \"a`b\", \"c\\d\" from t", DBType.BigQuery) shouldBe
      "select `a\\`b`, `c\\\\d` from t"
  }

  test("should quote the catalog column of show schemas in the dialect's quote") {
    def showSchemas(dbType: DBType): String =
      val unit   = CompilationUnit.fromWvletString("show schemas")
      val result = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
        .compileSingleUnit(unit)
      GenSQL.generateSQL(unit)(using result.context)
    showSchemas(DBType.BigQuery) shouldContain "catalog_name as `catalog`"
    showSchemas(DBType.Trino) shouldContain "catalog_name as \"catalog\""
    // Hive has no information_schema to read
    intercept[WvletLangException](showSchemas(DBType.Hive)).statusCode shouldBe
      StatusCode.NOT_IMPLEMENTED
  }

  test("should print an aliased subquery in one pair of parentheses") {
    for t <- Seq(DBType.Hive, DBType.Trino, DBType.DuckDB, DBType.Snowflake) do
      printSQL("select x from (select a as x from t) as s", t) shouldNotContain "( ("
      printSQL("select x from (select a from t union all select b from u) as s", t) shouldNotContain
        "( ("
      printSQL("select * from (values (1, 2)) as t(a, b)", t) shouldContain "(values (1, 2"
      printSQL("select * from (select * from (values (1, 2)) as t(a, b)) as s", t).replace(
        "( ",
        "("
      ) shouldNotContain "((select"
    printSQL("select * from (values (1)) as t(\"a b\")") shouldContain "as t(`a b`)"
  }

  test("should print a decimal with its leading zero") {
    printSQL("select a from t where a > .06") shouldContain "a > 0.06"
  }

  test("should list the columns of one input of a join that merges its key") {
    val a = "[[1, 'x']] as a(id, v)"
    val b = "{ from [['z', 1]] as b0(w, id) } as b"
    def compiled(wv: String, dbType: DBType = DBType.Hive): String =
      val unit   = CompilationUnit.fromWvletString(wv)
      val result = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
        .compileSingleUnit(unit)
      GenSQL.generateSQL(unit)(using result.context).replaceAll("\\s+", " ")
    // Hive leaves id out of b.*
    compiled(s"from ${a} left join ${b} on id select b.*") shouldContain "select b.w, b.id from"
    compiled(s"from ${a} left join ${b} on id select b.* where id is not null") shouldContain
      "select b.w, b.id from"
    compiled(s"from ${a} join ${b} on id select distinct a.v, b.*") shouldContain
      "select distinct a.v, b.w, b.id from"
    compiled(s"val b(w, id) = [['z', 1]]\nfrom ${a} join b on id select b.*") shouldContain
      "select b.w, b.id from"
    // A column without a name can't be listed
    compiled(s"from ${a} join { from ${a} select id, 1 + 2 } as b on id select b.*") shouldContain
      "select b.* from"
    compiled(s"from ${a} join ${b} on a.id = b.id select b.*") shouldContain "select b.* from"
    compiled(s"from ${a} join ${b} on id") shouldContain "select * from"
    compiled(s"from ${a} join ${b} on id select b.*", DBType.DuckDB) shouldContain "select b.* from"
  }

end HiveSqlGeneratorTest
