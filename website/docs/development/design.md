
# Design Philosophy

This page explains why Wvlet exists and the principles behind its syntax.

## Why Wvlet

Wvlet queries (saved as .wv files) provide an intuitive way to describe data processing pipelines. The Wvlet engine runs them directly, or the compiler turns them into SQL query sequences for a SQL engine.

### Traditional SQL Limitations

SQL's syntax often does not match the semantic order of data processing. Here is an example cited from _[A Critique of Modern SQL And A Proposal Towards A Simple and Expressive Query Language (CIDR '24)](https://www.cidrdb.org/cidr2024/papers/p48-neumann.pdf)_:

<center>
![semantic-order](../img/sql-semantic-order.png)
</center>


In SQL, the syntactic order of `SELECT ...` statements does not align with the actual data flow inside SQL engines.

Wvlet addresses this problem by starting queries with `from ...` (table scan statement), and then streamlining results through subsequent processing operators like `where`, `group by`, and `select`. This approach resembles passing table values through [a UNIX pipe](https://en.wikipedia.org/wiki/Pipeline_(Unix)):

```wvlet
-- Starts from table scan
from (table name)
where column = 'filtering condition'
...
where (more filtering conditions)
-- Grouping records by keys
group by key1, key2, ...
-- HAVING clause after group by
where (conditions for groups)
-- Specify columns to output
select c1, c2, ...
order by (ordering columns...)
```
This flow-style syntax allows for creating complex queries in a natural order and adding operators for testing or debugging data in the middle of the query. Google's SQL has also adopted this flow-style by introducing the pipe syntax to simplify writing SQL queries: _[SQL Has Problems. We Can Fix Them: Pipe Syntax In SQL (VLDB 2024)](https://research.google/pubs/sql-has-problems-we-can-fix-them-pipe-syntax-in-sql/)_.

### Modern SQL Challenges

The SQL standard (e.g., SQL-92) lacks essential features for managing multiple queries, such as:
- Reusing and generating queries
- Multi-query optimization, like incremental processing and pipeline execution
- Debugging or testing capabilities

SQL was not designed for today's complex data analytics needs. Wvlet modernizes the [50-year-old SQL](https://dl.acm.org/doi/10.1145/3649887), making it more intuitive and functional while incorporating software engineering best practices.

For more on Wvlet's motivation and design, see the presentation slides at Trino Summit 2024:

<center>
<iframe class="speakerdeck-iframe" frameborder="0" src="https://speakerdeck.com/player/4148a46ee4f24fb0816d1207439cbd33" title="Wvlet: A New Flow-Style Query Language For Functional Data Modeling and Interactive Data Analysis - Trino Summit 2024" allowfullscreen="true" ></iframe>
</center>

### One Size Doesn't Fit All

No single engine fits every workload. An in-process columnar engine suits local files and applications, a GPU suits heavy joins and aggregations, and a warehouse suits data that already lives there. Wvlet keeps one language across these choices, so each workload can run where it runs best:

- The Wvlet engine runs multi-threaded on the JVM and as a native binary, and the same engine compiled to JavaScript runs in Node.js and in the browser; the [playground](../usage/playground.md) runs queries in your browser with no server.
- An experimental GPU backend offloads joins and aggregations to NVIDIA GPUs (cudf), and falls back to the CPU for what the device can't run.
- For data in a warehouse, the compiler generates SQL for DuckDB, Trino, Snowflake, or Hive.

## Architecture

The Wvlet compiler parses `.wv` and `.sql` files, resolves names and types against the catalog and the [standard library](../syntax/stdlib.md), and produces a logical plan. The plan then either runs on the Wvlet engine or becomes SQL for a SQL engine. You can specify the directory to scan for .wv files with the `-w (workdir)` option.

```mermaid
flowchart LR
  subgraph wvlet[" "]
    query("Flow-style query<br/><small>.wv · .sql files</small>")
    compiler("Compiler<br/><small>parse · type check</small>")
    stdlib("Standard library")
    engine("Wvlet engine<br/><small>JVM · Node.js · browser · native</small>")
    sqlgen("SQL generator")
  end
  sql("DuckDB<br/>Trino<br/>Snowflake<br/>Hive")

  query ==>|Query| compiler
  stdlib -.- compiler
  compiler ==>|Logical plan| engine
  compiler ==>|Logical plan| sqlgen
  sqlgen ==>|SQL| sql

  classDef stage font-weight:600
  classDef lib font-weight:600
  classDef target font-weight:600
  class query,compiler,engine,sqlgen stage
  class stdlib lib
  class sql target
  linkStyle default stroke:#e6ad1f,stroke-width:4px
  linkStyle 1 stroke:#7f9aa0,stroke-width:2px,stroke-dasharray:4 4
```

- __Logical Plan__: Represents relational operators (e.g., scan, filter, projection) in a tree structure.
- __Wvlet Engine__: Optimizes the logical plan and executes it on columnar data in the same process.
- __SQL Generator__: Turns the logical plan into SQL statements in the target engine's dialect.
- [__Standard Library__](../syntax/stdlib.md): Provides common data type definitions with convenient operators while handling differences between SQL dialects.

## Core principles

The design of syntax should follow a typing order of left-to-right, top-to-bottom as much as possible to enable seamless typing so as not to distract the user from the flow of data processing. 

The language also needs to incorporate the best practices of software engineering in order to make the query reusable (modularity) and composable for building more complex queries and data processing pipelines.

 Each [relational operator](../syntax/query-syntax.md#relational-operators) processes the input table data and returns a new table data, but the returned data is not limited to a simple table format. It can be a nested objects with additional metadata to enrich the query results.

## Syntax Design Choices

### Use Lower Cases for Keywords

All keywords in Wvlet must be lower cases to reduce typing efforts and maintain the syntax consistency. In SQL, using both upper-cases or lower-cases like select or SELECT is allowed, but this makes the query format inconsistent between users or even in a single query. This also adds unnecessary complication to the parser implementation for managing upper-case keywords.  

### Consistent String Quotations

Use `'...'` (single quotes) and `"..."` (double quotes) for the convenience of writing string literals, and use `` `...` `` (back quotes) for describing column or table names, which might contain special characters or spaces.

### Edit Column At A Time

The SELECT statement in SQL is a complex operator that can do multiple operations simultaneously, including aggregation, adding, removing, or renaming columns, annotating columns with aliases, changing column orders, etc. Wvlet breaks down this functionality into different column-level operators, such as `agg`, `add`, `exclude`, `shift`, etc. With these new operators, users don't need to enumerate all columns in the SELECT statement, which makes the query more readable and easier to maintain.


```sql
SELECT 
  sum(c1),
  -- Rename c2 with an alias
  c2 as c2_new,
  -- skip c3 for exclusion
  -- Add a new computed column
  c4 + c5 as c101,
  -- Shift c6 and c7 to the end 
  c8, 
  ...
  ...,
  c100,
  c6,
  c7,
FROM tbl  
```

In Wvlet, you can clarify the intention of individual column operations:
```wvlet
from tbl
-- Add a simple aggregation 
add c1.sum
-- Rename c2 with an alias
rename c2 as c2_new
-- Exclude c3 column
exclude c3 
-- Add a new computed column
add c4 + c5 as c101
-- Shift c6 and c7 to the end
shift to right c6, c7
```

As tables of log data can have hundreds of columns, it is not practical to enumerate all columns in the SELECT statement. By breaking down the SELECT statement into multiple operators, users can focus on the data processing logic rather than the column enumeration.

### Use Less Contexts (Parentheses, Brackets, etc.)

Use less parenthesis and brackets to make the query more readable and easier to compose, not only for humans but also for query generators and LLMs. LLM is good at guessing the next query statements from the previous text, but it's poor to understand deeply nested query context, which is not always represented at the text level. For example, in query languages like Wvlet or SQL, detailed table schemas and its changes inside query statements are not always present in the query texts, so LLM might produce query texts using wrong schema due to hallucination.

Also, Wvlet queries need to be script-friendly. In SQL, to properly generate WHERE clause in SQL queries, you need to understand the context of SELECT ... WHERE statements. For example, adding multiple WHERE clauses is not allowed in SQL:
```sql
select * from tbl
where a = 1 
-- ERROR: Adding where is not allowed.
where b = 'Y'
```

So, the query generator needs to find WHERE clause to add more conditions:
```sql
select * from tbl
-- Conditions need to be concatenated with AND
where a = 1 AND b = 'Y' 
```

In Wvlet, writing multiple WHERE statement is totally acceptable:
```wvlet
from tbl
where a = 1 
-- You can add more conditions in separate lines
where b = 'Y'
```
You can just add additional relational operators to refine the query without tracking the previous context.

An exception is the subquery block `{...}`. This block is used to describe nested queries, and it is necessary to use parentheses to separate the subquery from the outer query context. In SQL, parentheses are used for both subquery and function arguments, which makes the query harder to read. In Wvlet, we use `{...}` for subquery blocks and `(...)` for function arguments.


### No Significant Indentation

To describe nested queries, we may be able to use parenthesized subquery `{...}` or significant indentations like Python or Scala 3. Although indentation-based syntaxes improve the readability, writing and parsing queries becomes harder for IDE or editors (e.g., parser, linter, query generators, etc.)

### Support Dot Notation

The modern programming languages support dot-notation for method chaining. SQL, designed around 1970s, however, does not support this feature, and always requires to use global function calls like this example:

```sql
cast(round(abs(sum(c1)), 1) as varchar)
```

In Wvlet, this can be written with dot-chain notation:
```wvlet
c1.sum.abs.round(1).to_string
```

Chaining functions like this also helps editors or IDEs to complement function names and arguments. Recently, DuckDB also supports [dot operator syntaxes](https://duckdb.org/docs/sql/functions/overview) for chaining function calls.

### Require Fixed Schema Only When Necessary

SQL enforces designing concrete table schema at all query stages. Even in subqueries, SQL requires full column names and fields with a fixed order. This requirement, however, introduces too early materialization of the column schema, which makes the query less flexible for schema changes based on the user requirement. 

Wvlet requires a schema only when it is necessary, such as when writing the query result to a file or a database table. This allows users to focus on the data processing logic rather than the schema design. 

## Minor Design Choices

- For expressions within string interpolation, we used `${...}` syntax, instead of `{...}` because we often want to include JSON data inside a string. Using `{...}` conflicts with JSON object notation.
  - Although adding JSON string as the first-class syntax was an option, we didn't pursue this direction because of the complexity of managing JSON tokens in the same grammar. Also, JSON is not always the best choice for describing table data and floating-point values.    
- Unlike ZetaSQL, which uses pipe operator `|>` to mix regular SQL and [pipe syntax](https://github.com/google/zetasql/blob/master/docs/pipe-syntax.md), Wvlet is a brand-new query language, isolated from SQL. So we don't need any such pipe operator for separating relational operators.
- For debug operator, using significant indent for the subsequent debug expressions was considered, but we decided to use `{...}` sub query block for enclosing debug statements.
- For `group by` operator, the default aggregation function for each column is `arbitrary` (`any`), which returns an arbitrary value from the grouped rows. This is because `arbitrary` is the most light-weight aggregation operator, which doesn't require reading all column values. When other type of aggregation is necessary, we can use `agg` operator to specify the aggregation function explicitly.
