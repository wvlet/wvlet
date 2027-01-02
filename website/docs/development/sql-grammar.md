---
sidebar_label: SQL Grammar
---

# SQL grammar

This page describes the SQL grammar that Wvlet's SQL parser accepts, for contributors who change the parser.

The parser, [`SqlParser.scala`](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/parser/SqlParser.scala), is the source of truth. If this page and the parser disagree, the parser is right.

`SqlParser` is a hand-written recursive-descent parser. Its grammar started from Apache Calcite's [SQL grammar](https://calcite.apache.org/docs/reference.html), and it now also accepts syntax from Trino, DuckDB, and Hive.

## Identifiers and keywords

Keyword tokens are defined in [`SqlToken.scala`](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/parser/SqlToken.scala). Keywords are case-insensitive. A keyword is reserved unless it is listed in `SqlToken.nonReservedKeywords`.

An identifier is an unquoted name, a non-reserved keyword, a double-quoted name (`"name"`), or a back-quoted name (`` `name` ``).

Some words in the grammar below, such as `BEGIN`, `COMMIT`, `CLONE`, `CASCADE`, `VERSION`, `LAMBDA`, `DIV`, and `WITHIN`, are not keyword tokens. The parser matches them as identifiers in the places where they have a meaning, so they can be used as names anywhere else.

### Reserved keywords

Reserved keywords have special meaning and cannot be used as unquoted identifiers:

`ALTER`, `AND`, `ARRAY`, `AS`, `ASOF`, `BETWEEN`, `BY`, `CASE`, `CAST`, `CREATE`, `CROSS`, `DEALLOCATE`, `DELETE`, `DISTINCT`, `DROP`, `ELSE`, `END`, `ESCAPE`, `EXCEPT`, `EXCLUDING`, `EXECUTE`, `EXISTS`, `EXTRACT`, `FALSE`, `FOR`, `FROM`, `FULL`, `GROUP`, `HAVING`, `IGNORE`, `IN`, `INCLUDING`, `INNER`, `INSERT`, `INTERSECT`, `INTO`, `IS`, `JOIN`, `LATERAL`, `LEFT`, `LIKE`, `LIMIT`, `MATCHED`, `NATURAL`, `NOT`, `NULL`, `NULLABLE`, `ON`, `ONLY`, `OR`, `ORDER`, `OUTER`, `OVER`, `OVERWRITE`, `PIVOT`, `PREPARE`, `QUALIFY`, `RECURSIVE`, `RESPECT`, `RIGHT`, `RLIKE`, `SELECT`, `SPECIFIC`, `TABLESAMPLE`, `THEN`, `TO`, `TRUE`, `TRY_CAST`, `UNBOUNDED`, `UNION`, `UNKNOWN`, `UNNEST`, `UNPIVOT`, `UPSERT`, `USING`, `VALUES`, `WHEN`, `WHERE`, `WINDOW`, `WITH`.

Some of them, such as `PIVOT` and `UNPIVOT`, have no grammar rule yet, but they are still reserved.

Where the grammar needs a name, such as an alias after `AS`, the parser also accepts a reserved keyword: `select 1 as select` parses.

### Non-reserved keywords

Non-reserved keywords have special meaning in certain contexts but can still be used as unquoted identifiers: table names, column names, aliases, or function names.

Examples of non-reserved keywords:
- `IF`, `REPLACE`, `TRIM`, `FILTER` - Can be used as function names: `if(condition, true_value, false_value)`
- `KEY`, `VALUE`, `PRIMARY`, `UNIQUE`, `INDEX` - Can be used as column names
- `DATE`, `TIME`, `TIMESTAMP`, `DECIMAL`, `JSON`, `MAP`, `INTERVAL` - Start a literal (`DATE '2024-01-01'`), and can also be used as column names or function names: `date(ts)`
- `FIRST`, `LAST`, `ASC`, `DESC`, `NULLS`, `OFFSET`, `FETCH` - Can be used as identifiers
- `ROW`, `ROWS`, `RANGE`, `PARTITION` - Can be used in window specifications or as identifiers
- `TABLE`, `SCHEMA`, `VIEW`, `CATALOG`, `DATABASE` - Can be used as table names
- `SET`, `RESET`, `SHOW`, `USE`, `UPDATE`, `MERGE`, `EXPLAIN`, `DESCRIBE` - Start a statement, and can be used as identifiers elsewhere
- And others related to DDL, `EXPLAIN` options, `SHOW` statements, and Hive's `CLUSTER BY`, `DISTRIBUTE BY`, and `SORT BY`

This allows for more flexible SQL writing without requiring quoted identifiers in many common cases.

## Grammar

```antlr4
statementList:
      { statement | transaction } [ ';' { statement | transaction } ]* [ ';' ]

transaction:
      BEGIN [ TRANSACTION | WORK ] ';'
      [ statement ';' ]*
      { COMMIT | ROLLBACK } [ TRANSACTION | WORK ]
      // Transactions don't nest

statement:
      setStatement
  |   resetStatement
  |   alterTable
  |   explain
  |   describe
  |   insert
  |   WITH [ RECURSIVE ] withItem [, withItem ]* insert
  |   delete
  |   updateStatement
  |   merge
  |   privilegeStatement
  |   createSchema
  |   createView
  |   createTable
  |   drop
  |   prepare
  |   execute
  |   deallocate
  |   query
  |   show
  |   use

setStatement:
      [ ALTER [ SYSTEM | SESSION ] ] SET [ SESSION ] qualifiedName '=' expression

resetStatement:
      [ ALTER [ SYSTEM | SESSION ] ] RESET qualifiedName
  |   [ ALTER [ SYSTEM | SESSION ] ] RESET ALL

alterTable:
      ALTER TABLE [ IF EXISTS ] qualifiedName alterTableAction

alterTableAction:
      RENAME TO qualifiedName
  |   RENAME COLUMN [ IF EXISTS ] column TO column
  |   ADD COLUMN [ IF NOT EXISTS ] column type [ columnAttribute ]*
  |   DROP COLUMN [ IF EXISTS ] column
  |   ALTER [ COLUMN ] column alterColumnAction
  |   SET AUTHORIZATION [ USER | ROLE ] identifier
  |   SET AUTHORIZATION '(' [ USER | ROLE ] identifier ')'
  |   SET PROPERTIES property [, property ]*
  |   EXECUTE identifier [ '(' argument [, argument ]* ')' ] [ WHERE booleanExpression ]

alterColumnAction:
      SET DATA TYPE type [ USING expression ]
  |   TYPE type [ USING expression ]
  |   SET DEFAULT expression
  |   SET NOT NULL
  |   DROP NOT NULL
  |   DROP DEFAULT

property:
      identifier '=' expression

explain:
      EXPLAIN ANALYZE [ VERBOSE ] explainable
  |   EXPLAIN [ '(' explainOption [, explainOption ]* ')' ] [ PLAN ] [ FOR ] explainable

explainOption:
      FORMAT { TEXT | GRAPHVIZ | JSON }
  |   TYPE { LOGICAL | DISTRIBUTED | VALIDATE | IO }

explainable:
      query                 // starting with SELECT or WITH
  |   insert
  |   updateStatement
  |   WITH [ RECURSIVE ] withItem [, withItem ]* insert
  |   values
  |   createSchema
  |   createView
  |   createTable
  |   merge
  |   delete
  |   show
  |   use

describe:
      DESCRIBE { INPUT | OUTPUT } statementName

insert:
      INSERT INTO [ TABLE ] qualifiedName [ '(' column [, column ]* ')' ] query
  |   INSERT OVERWRITE TABLE qualifiedName query

updateStatement:
      UPDATE qualifiedName SET assign [, assign ]* [ WHERE booleanExpression ]

merge:
      MERGE INTO qualifiedName [ [ AS ] alias ]
      USING tablePrimary [ [ AS ] alias ]
      ON booleanExpression  // equality of same-named columns of the two sides, joined by AND
      [ WHEN [ NOT ] MATCHED [ BY { SOURCE | TARGET } ] [ AND booleanExpression ] THEN mergeAction ]*
      // BY follows NOT MATCHED only. NOT MATCHED [ BY TARGET ] takes INSERT, the others UPDATE or DELETE

mergeAction:
      UPDATE SET assign [, assign ]*
  |   DELETE
  |   INSERT '(' column [, column ]* ')' VALUES '(' expression [, expression ]* ')'

privilegeStatement:
      GRANT privilege [, privilege ]* ON [ objectKind ] qualifiedName TO grantee
  |   REVOKE privilege [, privilege ]* ON [ objectKind ] qualifiedName FROM grantee

privilege:
      ALL [ PRIVILEGES ]
  |   name                  // e.g. SELECT, INSERT, USAGE

objectKind:
      CATALOG | DATABASE | SCHEMA | TABLE | CONNECTION | ORG | PROJECT | MACHINE | LOCATION

grantee:
      [ USER | GROUP | ORG ] { name | stringLiteral }

assign:
      identifier '=' expression

delete:
      DELETE FROM { qualifiedName | stringLiteral }
      [ WHERE booleanExpression ]

createSchema:
      CREATE [ OR REPLACE ] SCHEMA [ IF NOT EXISTS ] qualifiedName

createView:
      CREATE [ OR REPLACE ] VIEW qualifiedName AS query

createTable:
      CREATE [ OR REPLACE ] [ TABLE ] [ IF NOT EXISTS ] qualifiedName
      {
          CLONE qualifiedName
      |   [ '(' tableElement [, tableElement ]* ')' ]
          [ COMMENT stringLiteral ]
          [ WITH '(' property [, property ]* ')' ]
      |   [ '(' column [, column ]* ')' ]
          [ COMMENT stringLiteral ]
          [ WITH '(' property [, property ]* ')' ]
          AS query [ WITH [ NO ] DATA ]
      }
      // OR REPLACE and IF NOT EXISTS exclude each other; CLONE takes neither

tableElement:
      LIKE qualifiedName [ { INCLUDING | EXCLUDING } PROPERTIES ]
  |   column type [ columnAttribute ]*
  |   [ CONSTRAINT identifier ] { PRIMARY KEY | UNIQUE } '(' column ')'

columnAttribute:
      NOT NULL
  |   PRIMARY KEY
  |   UNIQUE
  |   COMMENT stringLiteral
  |   DEFAULT expression
  |   WITH '(' property [, property ]* ')'
  |   FIRST
  |   LAST
  |   AFTER column

drop:
      DROP [ TABLE ] [ IF EXISTS ] qualifiedName
  |   DROP VIEW [ IF EXISTS ] qualifiedName
  |   DROP SCHEMA [ IF EXISTS ] qualifiedName [ CASCADE | RESTRICT ]

prepare:
      PREPARE identifier { FROM | AS } explainable

argument:
      identifier { '=>' | '=' } expression

execute:
      EXECUTE identifier [ '(' [ expression [, expression ]* ] ')' ]
  |   EXECUTE identifier USING expression [, expression ]*

deallocate:
      DEALLOCATE [ PREPARE ] identifier

show:
      SHOW CREATE { TABLE | VIEW | SCHEMA | MATERIALIZED VIEW | FUNCTION } qualifiedName
  |   SHOW { DATABASES | SCHEMAS | TABLES } [ { FROM | IN } qualifiedName ] [ LIKE expression ]
  |   SHOW CATALOGS [ LIKE expression ]
  |   SHOW COLUMNS FROM qualifiedName [ LIKE expression ]
  |   SHOW FUNCTIONS [ LIKE expression ]
  |   SHOW GRANTS [ ON [ objectKind ] qualifiedName | TO grantee ]
  |   SHOW STATS FOR qualifiedName
  |   SHOW BRANCHES [ { FROM | IN } TABLE qualifiedName ]
  |   SHOW CURRENT ROLES [ { FROM | IN } qualifiedName ]
  |   SHOW ROLE GRANTS [ { FROM | IN } qualifiedName ]
  |   SHOW SESSION

use:
      USE qualifiedName

query:
      WITH [ RECURSIVE ] withItem [ , withItem ]* query
  |   queryTerm
      [ ORDER BY orderItem [, orderItem ]* ]
      { [ limitOffset ] [ hiveWriteClause ]* | [ hiveWriteClause ]* limitOffset }

queryTerm:
      setOperand
  |   queryTerm { UNION | EXCEPT } [ ALL | DISTINCT ] queryTerm
  |   queryTerm INTERSECT [ ALL | DISTINCT ] queryTerm
      // INTERSECT binds tighter than UNION and EXCEPT; all of them associate to the left

setOperand:
      select
  |   values
  |   '(' query ')'

withItem:
      name
      [ '(' typedColumn [, typedColumn ]* ')' ]
      AS '(' query ')'

typedColumn:
      column [ ':' type ]

orderItem:
      expression [ ASC | DESC ] [ NULLS FIRST | NULLS LAST ]

limitOffset:
      LIMIT { count | ALL } [ OFFSET start [ ROW | ROWS ] ]
  |   OFFSET start [ ROW | ROWS ] [ LIMIT { count | ALL } | fetchFirst ]
  |   fetchFirst

fetchFirst:
      FETCH { FIRST | NEXT } [ count ] { ROW | ROWS } ONLY

hiveWriteClause:
      CLUSTER BY expression [, expression ]*
  |   DISTRIBUTE BY expression [, expression ]*
  |   SORT BY orderItem [, orderItem ]*
      // CLUSTER BY can't be combined with DISTRIBUTE BY or SORT BY

select:
      SELECT [ ALL | DISTINCT ]
          projectItem [, projectItem ]*
      [ FROM tableExpression ]
      [ WHERE booleanExpression ]
      [ GROUP BY [ DISTINCT ] groupItem [, groupItem ]* ]
      [ HAVING booleanExpression ]
      [ WINDOW identifier AS windowSpec [, identifier AS windowSpec ]* ]
      [ QUALIFY booleanExpression ]
      [ USING SAMPLE usingSample ]    // samples the rows of FROM, before WHERE

projectItem:
      expression [ [ AS ] columnAlias ]
  |   functionCall AS '(' columnAlias [, columnAlias ]* ')'
  |   '*'
  |   tableAlias . *

tableExpression:
      tableReference
  |   tableExpression ',' tableReference
  |   tableExpression [ ASOF ] [ INNER | { LEFT | RIGHT | FULL } [ OUTER ] ] JOIN tableReference [ joinCondition ]
  |   tableExpression [ ASOF ] CROSS JOIN tableReference
  |   tableExpression NATURAL [ INNER | { LEFT | RIGHT | FULL } [ OUTER ] ] JOIN tableReference
  |   tableExpression LATERAL VIEW [ OUTER ] functionName '(' expression [, expression ]* ')'
          tableAlias [ AS columnAlias [, columnAlias ]* ]
  |   tableExpression tableSample [ AS alias ]    // after a joinCondition or a LATERAL VIEW: samples the joined rows

joinCondition:
      ON booleanExpression
  |   USING '(' column [, column ]* ')'

tableSample:
      TABLESAMPLE { SYSTEM | BERNOULLI | RESERVOIR } '(' sampleSize ')'

sampleSize:
      integer [ ROWS | '%' | PERCENT ]
  |   decimal [ '%' | PERCENT ]
  |   expression                    // a percentage
      // An integer without a unit is a percentage for SYSTEM and BERNOULLI, and a row count for RESERVOIR

usingSample:
      { SYSTEM | BERNOULLI | RESERVOIR } '(' sampleSize ')'
  |   sampleSize [ '(' { SYSTEM | BERNOULLI | RESERVOIR } ')' ]
      // Without a method, a row count uses RESERVOIR and a percentage SYSTEM

tableReference:
      tablePrimary
      [ [ AS ] alias [ '(' typedColumn [, typedColumn ]* ')' ] ]
      [ tableSample [ AS alias ] ]   // samples this table, not a join before it

tablePrimary:
      qualifiedName
  |   qualifiedName FOR VERSION AS OF integer
  |   qualifiedName '(' [ functionArg [, functionArg ]* ] ')'      // a table function
  |   stringLiteral                 // a data file, e.g., 'data.parquet'
  |   [ LATERAL ] '(' query ')'
  |   '(' tableExpression ')'
  |   UNNEST '(' expression [, expression ]* ')' [ WITH ORDINALITY ]
  |   values

values:
      VALUES valuesRow [, valuesRow ]*

valuesRow:
      '(' expression [, expression ]* ')'
  |   expression

groupItem:
      expression
  |   '(' expression [, expression ]* ')'
  |   CUBE '(' [ expression [, expression ]* ] ')'
  |   ROLLUP '(' [ expression [, expression ]* ] ')'
  |   GROUPING SETS '(' groupingSet [, groupingSet ]* ')'

groupingSet:
      '(' [ expression [, expression ]* ] ')'

expression:
      booleanExpression
      // Precedence, lowest first: OR, AND, NOT, IS, comparisons, IN and LIKE and BETWEEN, + and -, * / % // DIV, unary + and -

booleanExpression:
      booleanExpression OR booleanExpression
  |   booleanExpression AND booleanExpression
  |   { NOT | '!' } valueExpression
  |   valueExpression

valueExpression:
      comparison
  |   valueExpression comparisonOperator rangePredicate
  |   valueExpression IS [ NOT ] { NULL | TRUE | FALSE | UNKNOWN }
  |   valueExpression IS [ NOT ] DISTINCT FROM comparison

comparison:
      rangePredicate [ comparisonOperator rangePredicate ]

comparisonOperator:
      '=' | '!=' | '<>' | '<' | '>' | '<=' | '>='

rangePredicate:
      arithmeticExpression
  |   rangePredicate [ NOT ] IN '(' { query | valueExpression [, valueExpression ]* } ')'
  |   rangePredicate [ NOT ] LIKE arithmeticExpression [ ESCAPE valueExpression ]
  |   rangePredicate [ NOT ] RLIKE arithmeticExpression
  |   rangePredicate [ NOT ] BETWEEN arithmeticExpression AND arithmeticExpression

arithmeticExpression:
      arithmeticExpression { '+' | '-' } arithmeticExpression
  |   arithmeticExpression { '*' | '/' | '%' | '//' | DIV } arithmeticExpression
  |   { '+' | '-' } arithmeticExpression
  |   parameter
  |   primaryExpression

parameter:
      '?'
  |   '$' integer
  |   '$' identifier

primaryExpression:
      literal
  |   identifier
  |   '*'
  |   '(' expression ')'
  |   '(' query ')'
  |   EXISTS '(' query ')'
  |   CASE [ expression ] [ WHEN booleanExpression THEN expression ]* [ ELSE expression ] END
  |   { CAST | TRY_CAST } '(' expression AS type ')'
  |   primaryExpression '::' type
  |   TRIM '(' [ LEADING | TRAILING | BOTH ] [ expression ] FROM expression ')'
  |   TRIM '(' expression [, expression ] ')'
  |   EXTRACT '(' identifier FROM expression ')'
  |   functionCall // LEFT, RIGHT, and UNNEST are function names before '('
  |   primaryExpression '.' identifier
  |   primaryExpression '.' identifier '(' [ functionArg [, functionArg ]* ] ')' [ OVER window ]
  |   primaryExpression '[' expression ']'
  |   primaryExpression AT TIME ZONE primaryExpression
  |   primaryExpression [ IGNORE NULLS | RESPECT NULLS ] OVER window
  |   lambda
  |   [ ARRAY ] '[' [ expression [, expression ]* ] ']'
  |   ARRAY '(' [ expression [, expression ]* ] ')'
  |   MAP '{' [ expression ':' expression [, expression ':' expression ]* ] '}'
  |   MAP '(' [ expression [, expression ]* ] ')'
  |   INTERVAL [ '+' | '-' ] literal [ intervalField [ TO intervalField ] ]
  |   { DATE | TIME | TIMESTAMP } stringLiteral
  |   DECIMAL literal             // a string or a number
  |   JSON stringLiteral
  |   typeName stringLiteral        // e.g., IPADDRESS '10.0.0.1'

lambda:
      identifier '->' expression
  |   '(' [ identifier [, identifier ]* ] ')' '->' expression
  |   LAMBDA identifier [, identifier ]* ':' expression

functionCall:
      functionName '(' [ functionArg [, functionArg ]* ] ')' functionCallTail
  |   jsonObject
  |   jsonPathFunction
  |   listagg

functionCallTail:
      [ IGNORE NULLS | RESPECT NULLS ]
      [ OVER window ]
      [ FILTER '(' WHERE booleanExpression ')' ]

functionArg:
      [ DISTINCT ] expression [ ORDER BY orderItem [, orderItem ]* ]
  |   identifier { '=>' | ':=' } expression [ ORDER BY orderItem [, orderItem ]* ]
  |   identifier '=' expression     // a named argument of a table function only

jsonObject:
      JSON_OBJECT '(' [ jsonKeyValues ] [ jsonObjectModifier ]* ')'

jsonKeyValues:
      KEY expression VALUE expression [, KEY expression VALUE expression ]*
  |   expression ',' expression [, expression ',' expression ]*

jsonObjectModifier:
      { NULL | ABSENT } ON NULL
  |   { WITH | WITHOUT } UNIQUE { KEYS | KEY }

jsonPathFunction:
      { JSON_VALUE | JSON_QUERY } '(' expression [ FORMAT JSON ] ',' expression
      [ RETURNING type [ FORMAT JSON ] ]
      [ jsonWrapper ]
      [ { KEEP | OMIT } QUOTES [ ON SCALAR STRING ] ]
      [ jsonBehavior ON { EMPTY | ERROR } ]*
      ')'
      // FORMAT JSON after RETURNING, jsonWrapper, and QUOTES are for JSON_QUERY only

jsonWrapper:
      WITHOUT [ ARRAY ] WRAPPER
  |   WITH [ CONDITIONAL | UNCONDITIONAL ] [ ARRAY ] WRAPPER

jsonBehavior:
      NULL
  |   ERROR
  |   DEFAULT expression
  |   EMPTY ARRAY
  |   EMPTY OBJECT

listagg:
      LISTAGG '(' functionArg [, functionArg ]*
      [ ON OVERFLOW { ERROR | TRUNCATE [ stringLiteral ] { WITH | WITHOUT } COUNT } ]
      ')'
      [ WITHIN GROUP '(' ORDER BY orderItem [, orderItem ]* ')' ]
      functionCallTail

window:
      windowSpec
  |   identifier // a window of the WINDOW clause

windowSpec:
      '('
      [ identifier ] // the window of the WINDOW clause that this one extends
      [ PARTITION BY expression [, expression ]* ]
      [ ORDER BY orderItem [, orderItem ]* ]
      [ windowFrame ]
      ')'

windowFrame:
      { ROWS | RANGE } frameBound
  |   { ROWS | RANGE } BETWEEN frameBound AND frameBound
  |   { ROWS | RANGE } '[' [ integer ] ':' [ integer ] ']'

frameBound:
      UNBOUNDED { PRECEDING | FOLLOWING }
  |   CURRENT { ROW | ROWS }
  |   [ '+' | '-' ] integer { PRECEDING | FOLLOWING }

type:
      TIMESTAMP [ '(' integer ')' ] [ { WITH | WITHOUT } TIME ZONE ]
  |   typeName [ '(' typeParameter [, typeParameter ]* ')' ]
  |   typeName '<' typeParameter [, typeParameter ]* '>'

qualifiedName:
      identifier [ '.' identifier ]*
```

`UPSERT` doesn't parse today.
