package wvlet.lang.dbt

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.VariableValue
import wvlet.lang.compiler.WvletProject
import wvlet.uni.io.IO
import wvlet.uni.test.UniTest

import scala.collection.immutable.ListMap

class DbtImporterTest extends UniTest:

  private val projectYml =
    """name: shop
      |vars:
      |  min_amount: 10
      |models:
      |  shop:
      |    +materialized: table
      |    staging:
      |      +materialized: view
      |""".stripMargin

  private def convert(files: (String, String)*): DbtImportResult = DbtImporter.convert(
    ListMap.from(("dbt_project.yml" -> projectYml) +: files)
  )

  test("should convert a model with ref, var, and folder materializations") {
    val r = convert(
      "seeds/raw_orders.csv" -> "id,amount,ordered_at,note\n1,10,2024-01-01,\n2,2.5,2024-01-02,x\n",
      "models/staging/stg_orders.sql" -> "select id, amount from {{ ref('raw_orders') }}",
      "models/big_orders.sql"         ->
        "select * from {{ ref('stg_orders') }} where amount >= {{ var('min_amount') }}"
    )
    r.todos shouldBe Nil
    r.models shouldBe 2
    r.seeds shouldBe 1
    val stg = r.files("models/stg_orders.wv")
    stg shouldContain "model stg_orders with { materialized: 'view' } = {"
    stg shouldContain "from raw_orders"
    val big = r.files("models/big_orders.wv")
    big shouldContain "model big_orders with { materialized: 'table' } = {"
    big shouldContain "amount >= var.min_amount"
    val seed = r.files("seeds/raw_orders.wv")
    seed shouldContain "model raw_orders with { materialized: 'table' } = {"
    seed shouldContain "[1, '10'::double, '2024-01-01'::date, null]"
    seed shouldContain "as raw_orders(id, amount, ordered_at, note)"
    r.files.keySet shouldContain "dbt_project.wv"
    r.files.keySet shouldContain DbtImporter.reportFile
  }

  test("should refuse names and folders that lead out of the project or the output folder") {
    def refused(files: (String, String)*): String =
      val e = intercept[WvletLangException](convert(files*))
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage
    for name <- Seq("../../other/models/orders", "a\\\\..\\\\b", "a\\nb") do
      refused(
        "models/m.sql"       -> "select 1 as id",
        "snapshots/snap.yml" -> s"""snapshots:
             |  - name: "${name}"
             |    relation: ref('m')
             |    config:
             |      strategy: check
             |      unique_key: id
             |      check_cols: all
             |""".stripMargin
      ) shouldContain "can't name a file"
    for path <- Seq("../..", "models/../../x", "..") do
      refused("dbt_project.yml" -> s"name: shop\nmodel-paths: [\"${path}\"]\n") shouldContain
        "leads out of the project"
  }

  test("should take config() over schema.yml and dbt_project.yml") {
    val r = convert(
      "models/staging/m.sql" ->
        "{{ config(materialized='incremental', unique_key='id') }}\nselect 1 as id",
      "models/staging/e.sql"      -> "select 1 as id",
      "models/staging/schema.yml" -> """models:
          |  - name: e
          |    config:
          |      materialized: ephemeral
          |      alias: e2
          |""".stripMargin
    )
    r.files("models/m.wv") shouldContain "with { materialized: 'incremental' }"
    // ephemeral is the default of Wvlet models, so only the alias remains
    r.files("models/e.wv") shouldContain "model e with { alias: 'e2' } = {"
  }

  test("should drop is_incremental() blocks with a note") {
    val r = convert(
      "models/inc.sql" -> """{{ config(materialized='incremental') }}
          |select * from {{ source('raw', 'events') }}
          |{% if is_incremental() %}
          |where ts > (select max(ts) from {{ this }})
          |{% endif %}
          |""".stripMargin,
      "models/sources.yml" -> """sources:
          |  - name: raw
          |    schema: landing
          |    tables:
          |      - name: events
          |        identifier: event_log
          |""".stripMargin
    )
    r.todos shouldBe Nil
    val inc = r.files("models/inc.wv")
    inc shouldContain "from landing.event_log"
    inc.contains("max") shouldBe false
    r.notes.map(_.message).mkString shouldContain "is_incremental()"
  }

  test("should keep unsupported models as TODOs with the original code") {
    val r = convert(
      "models/a.sql" -> "select {{ dbt_utils.star(ref('b')) }} from {{ ref('b') }}",
      "models/b.sql" -> "select 1 as x",
      "models/c.sql" -> "select * from {{ ref('missing') }}",
      "models/k.sql" ->
        "{{ config(materialized='incremental', unique_key='id') }}\nselect {{ dbt_utils.star(ref('b')) }} from {{ ref('b') }}"
    )
    r.todos.map(_.file) shouldBe List("models/a.wv", "models/c.wv", "models/k.wv")
    // The key declaration the definition extends is part of the header
    r.files("models/k.wv") shouldContain "-- Rewrite as: type k_key = {\n--     id: any primary key"
    // Unknown refs aren't Wvlet relations
    r.files("models/c.wv") shouldNotContain "-- Reads:"
    val a = r.files("models/a.wv")
    a shouldContain "-- TODO(dbt): line 1: `dbt_utils` is not supported"
    a shouldContain "-- select {{ dbt_utils.star(ref('b')) }}"
    // The header gives an agent what it needs to rewrite the model
    a shouldContain "-- Rewrite as: model a with { materialized: 'table' } = { ... }"
    a shouldContain "-- Reads: b"
    a shouldContain s"-- Guide: wvlet skill show ${DbtImporter.skillGuide}"
    // The model itself is commented out, so nothing runs a wrong query
    a.linesIterator.exists(_.startsWith("model ")) shouldBe false
    r.files("models/c.wv") shouldContain "no model, seed, or snapshot named missing"
    r.files(DbtImporter.reportFile) shouldContain "`models/a.wv`"
  }

  test("should convert generic and singular data tests") {
    val r = convert(
      "models/customers.sql" -> "select 1 as id, 'a' as status",
      "models/orders.sql"    -> "select 1 as id, 1 as customer_id",
      "models/schema.yml"    -> """models:
          |  - name: customers
          |    columns:
          |      - name: id
          |        data_tests: [unique, not_null]
          |      - name: status
          |        data_tests:
          |          - accepted_values:
          |              arguments:
          |                values: ['a', 'b']
          |  - name: orders
          |    columns:
          |      - name: customer_id
          |        tests:
          |          - relationships:
          |              to: ref('customers')
          |              field: id
          |          - dbt_expectations.expect_column_values_to_be_between:
          |              min_value: 0
          |""".stripMargin,
      "tests/no_orphans.sql" -> "select id from {{ ref('orders') }} where customer_id is null"
    )
    val customers = r.files("tests/customers.wv")
    customers shouldContain """from customers
        |where id is not null
        |group by id
        |agg _.count as n
        |where n > 1
        |test _.size should be 0""".stripMargin
    customers shouldContain "where status is not null and status not in ('a', 'b')"
    val orders = r.files("tests/orders.wv")
    orders shouldContain "left join customers as parent on child.customer_id = parent.id"
    orders shouldContain "-- TODO(dbt): dbt_expectations.expect_column_values_to_be_between"
    r.todos.map(_.file) shouldBe List("tests/orders.wv")
    r.files("tests/no_orphans.wv") shouldContain "test _.size should be 0"
    r.tests shouldBe 5
  }

  test("should comment out tests of a model that wasn't converted") {
    val r = convert(
      "models/m.sql"      -> "select {{ run_query('x') }}",
      "models/schema.yml" -> """models:
          |  - name: m
          |    columns:
          |      - name: id
          |        data_tests: [not_null]
          |""".stripMargin
    )
    r.files("tests/m.wv") shouldContain
      "-- TODO(dbt): not_null(id) on m: the model wasn't converted"
    r.files("tests/m.wv").contains("\nfrom m") shouldBe false
  }

  test("should skip disabled models with a note") {
    val r = convert("models/off.sql" -> "{{ config(enabled=false) }}\nselect 1")
    r.files.contains("models/off.wv") shouldBe false
    r.notes.map(_.message).mkString shouldContain "disabled"
  }

  test("should apply configs set directly under models:") {
    val r = DbtImporter.convert(
      ListMap(
        "dbt_project.yml" -> "name: p\nmodels:\n  +materialized: table\n",
        "models/m.sql"    -> "select 1 as id"
      )
    )
    r.files("models/m.wv") shouldContain "materialized: 'table'"
  }

  test("should skip the tests of a disabled model with a note") {
    val r = convert(
      "models/off.sql"    -> "{{ config(enabled=false) }}\nselect 1 as id",
      "models/schema.yml" -> """models:
          |  - name: off
          |    columns:
          |      - name: id
          |        data_tests: [not_null]
          |""".stripMargin
    )
    r.todos shouldBe Nil
    r.notes.map(_.message).mkString shouldContain "not_null(id) test is disabled"
  }

  test("should convert a singular test with config()") {
    val r = convert(
      "models/m.sql" -> "select 1 as id",
      "tests/t.sql"  -> "{{ config(severity='warn') }}\nselect * from {{ ref('m') }} where id < 0"
    )
    r.todos shouldBe Nil
    r.files("tests/t.wv") shouldContain "test _.size should be 0"
  }

  test("should declare the unique_key of an incremental model as its key") {
    val r = convert(
      "models/k.sql" ->
        "{{ config(materialized='incremental', unique_key=['id', 'day']) }}\nselect 1 as id, 2 as day",
      "models/t.sql" -> "{{ config(materialized='table', unique_key='id') }}\nselect 1 as id",
      "models/x.sql" ->
        "{{ config(materialized='incremental', unique_key='id || day') }}\nselect 1 as id, 2 as day"
    )
    val k = r.files("models/k.wv")
    k shouldContain "type k_key = {\n  id: any primary key\n  day: any primary key\n}"
    k shouldContain "model k extends k_key with { materialized: 'incremental' } = {"
    // A table rebuilds in full, so its unique_key needs no key
    r.files("models/t.wv") shouldNotContain "extends"
    r.files("models/x.wv") shouldNotContain "extends"
    val notes = r.notes.map(n => s"${n.file}: ${n.message}")
    notes.exists(n => n.startsWith("models/k.wv") && n.contains("unique_key")) shouldBe false
    notes.exists(n => n.startsWith("models/x.wv") && n.contains("unique_key id || day")) shouldBe
      true
  }

  private def notesOf(r: DbtImportResult): List[String] = r
    .notes
    .map(n => s"${n.file}: ${n.message}")

  private val rawSources =
    "models/sources.yml" -> """sources:
      |  - name: raw
      |    tables: [{name: customers}, {name: orders}]
      |""".stripMargin

  test("should convert snapshots, and the models that read them") {
    val r = convert(
      rawSources,
      "snapshots/customers_snapshot.sql" ->
        """{% snapshot customers_snapshot %}
          |{{ config(target_schema='history', unique_key='id', strategy='timestamp', updated_at='updated_at') }}
          |select * from {{ source('raw', 'customers') }}
          |{% endsnapshot %}
          |""".stripMargin,
      "snapshots/snapshots.yml" -> """snapshots:
          |  - name: customers_snapshot
          |    description: Customers over time
          |    columns:
          |      - name: id
          |        data_tests: [not_null]
          |      - name: dbt_valid_from
          |        data_tests: [not_null]
          |  - name: orders_snapshot
          |    relation: source('raw', 'orders')
          |    config:
          |      unique_key: [id, line]
          |      strategy: check
          |      check_cols: [status, amount]
          |      hard_deletes: invalidate
          |      tags: [daily]
          |""".stripMargin,
      "models/history.sql" ->
        "select id, dbt_valid_from, 'dbt_valid_to' as label from {{ ref('customers_snapshot') }}",
      "models/latest.sql" -> "select max(DBT_VALID_FROM) as t from {{ ref('history') }}",
      "models/other.sql"  -> "select dbt_valid_from from {{ source('raw', 'orders') }}",
      "tests/no_gap.sql"  ->
        "select * from {{ ref('customers_snapshot') }} where dbt_valid_to < dbt_valid_from"
    )
    r.todos shouldBe Nil
    r.files("snapshots/customers_snapshot.wv") shouldBe
      """-- Converted from dbt snapshot snapshots/customers_snapshot.sql by wvlet import dbt
        |type customers_snapshot_key = {
        |  id: any primary key
        |}
        |
        |model customers_snapshot extends customers_snapshot_key with { materialized: 'snapshot', schema: 'history', updated_at: updated_at, deleted_rows: 'ignore' } = {
        |  from raw.customers
        |  select *
        |}
        |""".stripMargin
    r.files("snapshots/orders_snapshot.wv") shouldContain
      "with { materialized: 'snapshot', compare: [status, amount] } = {"
    r.files("snapshots/orders_snapshot.wv") shouldContain "  line: any primary key"
    r.files("models/history.wv") shouldContain "valid_from"
    r.files("models/history.wv") shouldNotContain "dbt_valid_from,"
    r.files("models/history.wv") shouldContain "'dbt_valid_to'"
    r.files("models/latest.wv") shouldNotContain "DBT_VALID_FROM"
    // A column of a source that no snapshot of this project makes
    r.files("models/other.wv") shouldContain "dbt_valid_from"
    r.files("tests/no_gap.wv") shouldContain "valid_to < valid_from"
    r.files("tests/customers_snapshot.wv") shouldContain "where valid_from is null"
    notesOf(r) shouldContain
      "snapshots/customers_snapshot.wv: customers_snapshot: properties not converted: description"
    notesOf(r) shouldContain "snapshots/orders_snapshot.wv: configs not converted: tags"
    notesOf(r) shouldContain
      "models/history.wv: dbt_valid_from and dbt_valid_to are now valid_from and valid_to"
    r.models shouldBe 3
    r.summary("out") shouldContain "3 models, 0 seeds, 2 snapshots, 3 data tests"
    r.files(DbtImporter.reportFile) shouldContain "| Snapshots | 2 | 0 |"
    r.files(DbtImporter.reportFile) shouldContain "Snapshots start with an empty history"
  }

  test("should keep a snapshot without a counterpart as a TODO of its own") {
    def snapshot(config: String) =
      s"{% snapshot s %}\n{{ config(${config}) }}\nselect * from {{ source('raw', 'orders') }}\n{% endsnapshot %}"
    val key = "unique_key='id'"
    val ts  = s"${key}, strategy='timestamp', updated_at='updated_at'"
    for (config, message) <- List(
        "strategy='check', check_cols='all'"                      -> "column names in unique_key",
        "strategy='check', check_cols='all', unique_key='a || b'" -> "column names in unique_key",
        s"${key}, strategy='timestamp', updated_at='a::date'"     -> "a column name in updated_at",
        s"${key}, strategy='check'"                               -> "in check_cols",
        s"${key}, strategy='mine'"                           -> "strategy mine is not supported",
        s"${ts}, hard_deletes='new_record'"                  -> "hard_deletes: new_record",
        s"${ts}, dbt_valid_to_current=\"date '9999-12-31'\"" -> "dbt_valid_to_current"
      )
    do
      val r = convert(rawSources, "snapshots/s.sql" -> snapshot(config))
      r.todos.map(_.file) shouldBe List("snapshots/s.wv")
      r.todos.head.message shouldContain message
      r.files("snapshots/s.wv") shouldContain "-- Reads: raw.orders"
      r.files(DbtImporter.reportFile) shouldContain "| Snapshots | 0 | 1 |"
    val r = convert(
      rawSources,
      "snapshots/s.sql"  -> snapshot("strategy='mine'"),
      "snapshots/ok.sql" -> snapshot(ts).replace("snapshot s ", "snapshot ok "),
      "models/a.sql"     -> "select * from {{ ref('s') }}",
      "models/b.sql"     -> "select dbt_scd_id from {{ ref('ok') }}"
    )
    r.todos.map(t => t.file -> t.message).drop(1) shouldBe
      List(
        "models/a.wv" -> "line 1: `ref('s')` of a snapshot that isn't converted is not supported",
        "models/b.wv" -> "a Wvlet snapshot has no column dbt_scd_id"
      )
  }

  private def timestampSnapshot(name: String, from: String = "source('raw', 'customers')") =
    s"snapshots/${name}.sql" -> s"""{% snapshot ${name} %}
         |{{ config(unique_key='id', strategy='timestamp', updated_at='updated_at') }}
         |select * from {{ ${from} }}
         |{% endsnapshot %}""".stripMargin

  test("should find the readers of a snapshot behind macros, comments, and stars") {
    val r = convert(
      rawSources,
      timestampSnapshot("snap"),
      "macros/current.sql"  -> "{% macro history() %}{{ ref('snap') }}{% endmacro %}",
      "models/by_macro.sql" -> "select id from {{ history() }} where dbt_valid_to is null",
      "models/comment.sql"  ->
        "select id, -- the customer's id\n dbt_valid_from from {{ ref('snap') }} where id <> 'x'",
      "models/collision.sql" ->
        "select *, coalesce(dbt_valid_to, now()) as valid_to from {{ ref('snap') }}",
      "models/listed.sql" -> "select id, dbt_valid_from as valid_from from {{ ref('snap') }}",
      "models/child.sql"  -> "select 1 as id, now() as since",
      "models/schema.yml" -> """models:
          |  - name: child
          |    columns:
          |      - name: since
          |        data_tests:
          |          - relationships: {to: ref('snap'), field: dbt_valid_from}
          |snapshots:
          |  - name: snap
          |    columns:
          |      - name: dbt_scd_id
          |        data_tests: [unique]
          |""".stripMargin
    )
    r.files("models/by_macro.wv") shouldContain "where valid_to is null"
    r.files("models/comment.wv") shouldNotContain "dbt_valid_from"
    r.files("models/listed.wv") shouldContain "valid_from"
    r.files("tests/child.wv") shouldContain "child.since = parent.valid_from"
    r.todos.map(t => t.file -> t.message) shouldBe
      List(
        "models/collision.wv" ->
          "the query has a column valid_from or valid_to, which the snapshot it reads now has. List the columns instead of *",
        "tests/snap.wv" -> "unique(dbt_scd_id) on snap: a Wvlet snapshot has no column dbt_scd_id"
      )
  }

  test("should read the configs of a snapshot as dbt does") {
    val r = DbtImporter.convert(
      ListMap(
        "dbt_project.yml" -> """name: shop
          |snapshots:
          |  shop:
          |    +target_schema: history
          |    +alias:
          |    jinja:
          |      +target_schema: "{{ target.schema }}_history"
          |""".stripMargin,
        rawSources,
        // Reads a snapshot that comes later
        timestampSnapshot("a", "ref('b')"),
        timestampSnapshot("b"),
        "snapshots/c.sql" -> s"{# ${timestampSnapshot("old")._2} #}\n${timestampSnapshot("c")._2}",
        "snapshots/jinja/d.sql" -> timestampSnapshot("d")._2,
        "snapshots/e.sql"       -> "{% snapshot e %}select 1 as id{% endsnapshot %}",
        "snapshots/on.sql"      ->
          timestampSnapshot("on")._2.replace("config(", "config(enabled=true, "),
        "snapshots/s.yml" -> """snapshots:
          |  - name: on
          |    config: {enabled: false}
          |  - name: e
          |    config: {unique_key: id, strategy: mine, tags: [daily]}
          |""".stripMargin
      )
    )
    r.files("snapshots/a.wv") shouldContain "from b"
    r.files("snapshots/a.wv") shouldContain "schema: 'history', updated_at"
    r.files.contains("snapshots/old.wv") shouldBe false
    r.files("snapshots/c.wv") shouldContain "model c extends c_key"
    r.files("snapshots/on.wv") shouldContain "materialized: 'snapshot'"
    r.todos.map(t => t.file -> t.message) shouldBe
      List(
        "snapshots/d.wv" -> "Jinja in the config target_schema of a YAML file is not supported",
        "snapshots/e.wv" -> "the snapshot strategy mine is not supported"
      )
    notesOf(r) shouldContain
      "snapshots/e.wv: configs from other files: target_schema: history, unique_key: id, strategy: mine, tags: [daily]"
  }

  test("should note the properties of sources and models that aren't converted") {
    val r = convert(
      "models/orders.sql" -> "select 1 as id, 2 as amount",
      "models/schema.yml" -> """sources:
          |  - name: raw
          |    loaded_at_field: updated_at
          |    freshness:
          |      warn_after: {count: 12, period: hour}
          |    tables:
          |      - name: orders
          |        description: Raw orders
          |        freshness:
          |          error_after: {count: 24, period: hour}
          |models:
          |  - name: orders
          |    description: Orders, one row each
          |    columns:
          |      - name: id
          |        description: Order key
          |      - name: amount
          |        description: In dollars
          |        data_type: decimal
          |exposures:
          |  - name: weekly_report
          |    type: dashboard
          |""".stripMargin
    )
    r.todos shouldBe Nil
    notesOf(r) shouldBe
      List(
        "models/orders.wv: orders: properties not converted: description; description of id, amount; data_type of amount",
        "models/schema.yml: source raw: properties not converted: loaded_at_field; freshness",
        "models/schema.yml: source raw.orders: properties not converted: description; freshness",
        "models/schema.yml: not converted: exposures (weekly_report)"
      )
    r.files(DbtImporter.reportFile) shouldContain "- `models/schema.yml`: source raw: "
  }

  test("should note the configs of a model, also when the model becomes a TODO") {
    val config = "{{ config(post_hook='grant select', on_schema_change='fail', tags=['nightly']) }}"
    val r      = convert(
      "models/a.sql" -> s"${config}\nselect 1 as x",
      "models/b.sql" -> s"${config}\nselect {{ dbt_utils.star(ref('a')) }} from {{ ref('a') }}"
    )
    val message = "configs not converted: post_hook, on_schema_change, tags"
    notesOf(r) shouldBe List(s"models/a.wv: ${message}", s"models/b.wv: ${message}")
  }

  test("should note the parts of the project that aren't converted") {
    val r = DbtImporter.convert(
      ListMap(
        "dbt_project.yml" -> """name: shop
          |on-run-end: ["grant usage on schema x to y"]
          |snapshots:
          |  shop:
          |    +target_schema: snapshots
          |""".stripMargin,
        "packages.yml"       -> "packages:\n  - package: dbt-labs/dbt_utils\n    version: 1.3.0\n",
        "analyses/adhoc.sql" -> "select 1"
      )
    )
    notesOf(r) shouldBe
      List(
        "dbt_project.yml: not converted: on-run-end",
        "packages.yml: packages are not converted: dbt-labs/dbt_utils",
        "analyses/adhoc.sql: analyses are not converted"
      )
  }

  test("should convert the data tests of seeds, and note the configs of tests") {
    val r = convert(
      "seeds/countries.csv" -> "code,name\njp,Japan\n",
      "seeds/schema.yml"    -> """seeds:
          |  - name: countries
          |    config:
          |      quote_columns: true
          |    columns:
          |      - name: code
          |        data_tests:
          |          - unique:
          |              severity: warn
          |              config: {store_failures: true}
          |          - not_null:
          |              where: "code <> ''"
          |""".stripMargin,
      "tests/off.sql"  -> "{{ config(enabled=false) }}\nselect 1",
      "tests/warn.sql" ->
        "{{ config(severity='warn') }}\nselect * from {{ ref('countries') }} where name is null"
    )
    r.tests shouldBe 2
    r.todos.map(_.message) shouldBe
      List("not_null(code) on countries: not_null: the `where` config is not supported")
    r.files.contains("tests/off.wv") shouldBe false
    notesOf(r) shouldBe
      List(
        "seeds/countries.wv: configs not converted: quote_columns",
        "tests/countries.wv: countries: unique(code): configs not converted: store_failures",
        "tests/off.wv: the test is disabled (enabled: false), so it isn't converted"
      )
    r.files("tests/countries.wv") shouldContain
      "model countries_code_unique with { test_severity: 'warn' } = {\n  from countries"
    r.files("tests/warn.wv") shouldContain "model warn with { test_severity: 'warn' } = {"
  }

  test("should read dbt variables that are whole values as project variables") {
    val project =
      """name: shop
        |vars:
        |  start_date: '2026-01-01'
        |  min_amount: 10
        |  quote: "it's"
        |  active: true
        |  rate: 1.5
        |  days: 7
        |  statuses: [paid, sent]
        |  shop:
        |    region: eu
        |""".stripMargin
    val r = convert(
      "dbt_project.yml" -> project,
      "models/a.sql"    -> """select *, '{{ var('region') }}' as region from raw.orders
          |where ordered_on >= '{{ var("start_date") }}' and amount > {{ var('min_amount') }}
          |  and active = {{ var('active') }} and note <> 'x'""".stripMargin,
      "models/b.sql" ->
        """select 'eu-{{ var('region') }}' as code, amount * {{ var('rate') }} as amount
          |from raw.orders where status in ('{{ var('statuses') | join("', '") }}')
          |limit {{ var('days') }}""".stripMargin,
      "models/c.sql" ->
        "select 1 as id {% if var('active') %}, {{ var('days') }} as days{% endif %}, {{ var('none', 5) }} as n",
      "tests/t.sql" -> "select * from {{ ref('a') }} where amount < {{ var('min_amount') }}"
    )
    r.todos shouldBe Nil
    val a = r.files("models/a.wv")
    for code <- List(
        "var.region as region",
        "ordered_on >= var.start_date",
        "amount > var.min_amount",
        "active = var.active"
      )
    do
      a shouldContain code
    val b = r.files("models/b.wv")
    b shouldNotContain "var."
    b shouldContain "'eu-eu'"
    b shouldContain "limit 7"
    r.files("models/c.wv") shouldContain "var.days as days"
    r.files("tests/t.wv") shouldContain "amount < var.min_amount"
    // Only the variables that the output reads
    r.files("wvlet.json") shouldBe """{
        |  "vars": {
        |    "active": true,
        |    "days": 7,
        |    "min_amount": 10,
        |    "region": "eu",
        |    "start_date": "2026-01-01"
        |  }
        |}
        |""".stripMargin
    notesOf(r) shouldBe
      List(
        "models/b.wv: the value of var() is written into the query, so `--var` doesn't change it there: region, rate, statuses, days",
        "models/c.wv: the value of var() is written into the query, so `--var` doesn't change it there: active, none"
      )
  }

  test("should write the values of dbt variables where a project variable means something else") {
    def converted(sql: String): DbtImportResult = convert(
      "dbt_project.yml" -> """name: shop
          |vars:
          |  n: 2
          |  pair: "paid', 'sent"
          |  escaped: "it''s"
          |  plain: "say \"hi\""
          |""".stripMargin,
      "models/a.sql" -> sql
    )
    for (sql, code) <- List(
        "select id from raw.t where status in ('{{ var(\"pair\") }}')"     -> "'sent'",
        "select id from raw.t where name = '{{ var('escaped') }}'"         -> "it",
        "select count(*) as \"Orders > {{ var('n') }} EUR\" from raw.t"    -> "Orders > 2 EUR",
        "select id from raw.t where note = 'a\nb = {{ var('n') }}'"        -> "b = 2",
        "select id, x from raw.t order by 1, {{ var('n') }}"               -> "2",
        "select x, y, count(*) as c from raw.t group by 1, {{ var('n') }}" -> "count"
      )
    do
      val r = converted(sql)
      r.todos shouldBe Nil
      r.files("models/a.wv") shouldContain code
      r.files("models/a.wv") shouldNotContain "var."
      r.files.contains("wvlet.json") shouldBe false
      notesOf(r).size shouldBe 1
    val quoted = converted("select id from raw.t where name = '{{ var('plain') }}'")
    quoted.files("models/a.wv") shouldContain "name = var.plain"
    quoted.files("wvlet.json") shouldContain "\"plain\": \"say \\\"hi\\\"\""
  }

  test("should not declare the variables of tests that aren't converted") {
    val r = convert(
      "dbt_project.yml" -> "name: shop\nvars:\n  n: 2\n",
      "models/a.sql"    -> "select 1 as id",
      "tests/off.sql"   ->
        "{{ config(enabled=false) }}\nselect * from {{ ref('a') }} where id > {{ var('n') }}",
      "tests/w.sql" ->
        "{{ config(where='id > 0') }}\nselect * from {{ ref('a') }} where id > {{ var('n') }}"
    )
    r.files.contains("wvlet.json") shouldBe false
  }

  test("should keep the settings of a wvlet.json when a project is converted again") {
    val dir  = IO.createTempDirectory(prefix = "dbt-import").path
    val file = s"${dir}/${WvletProject.ManifestFileName}"
    SourceIO.writeString(file, """{ "name": "mine", "vars": { "n": 5, "own": "x" } }""")
    val r = convert(
      "dbt_project.yml" -> "name: shop\nvars:\n  n: 2\n  m: 3\n",
      "models/a.sql"    -> "select id from raw.t where id > {{ var('n') }} and id < {{ var('m') }}"
    )
    DbtImporter.write(r, dir, force = true)
    val manifest = WvletProject.readManifest(file)
    manifest.name shouldBe Some("mine")
    manifest.variables.values shouldBe
      List(
        "n"   -> VariableValue.Integer(5),
        "own" -> VariableValue.Text("x"),
        "m"   -> VariableValue.Integer(3)
      )
  }

  test("should write the values of dbt variables when var is the name of a table") {
    val r = convert(
      "dbt_project.yml" -> "name: shop\nvars:\n  days: 7\n",
      "models/a.sql"    -> "select var.id, {{ var('days') }} as days from raw.variants var"
    )
    r.todos shouldBe Nil
    r.files("models/a.wv") shouldContain "7 as days"
    r.files.contains("wvlet.json") shouldBe false
  }

  test("should write tests that read no model as models, which a build tests") {
    val r = convert(
      "models/m.sql"          -> "select * from {{ source('raw', 'events') }}",
      "models/raw_events.sql" -> "select 1 as id",
      "models/sources.yml"    -> """sources:
          |  - name: raw
          |    tables:
          |      - name: events
          |        columns:
          |          - name: id
          |            data_tests: [not_null, not_null]
          |""".stripMargin,
      "models/broken.sql" -> "select {{ dbt_utils.star(ref('m')) }} from {{ ref('m') }}",
      // A ref in a comment isn't a read
      "tests/m.sql" ->
        "-- depends on {{ ref('m') }}\nselect * from {{ source('raw', 'events') }} where id < 0",
      "tests/broken.sql" ->
        "{{ config(severity='warn') }}\nselect * from {{ ref('m') }} where name = 'a\nb'",
      "tests/sub.sql" ->
        "select * from {{ source('raw', 'events') }} where id not in (select id from {{ ref('m') }})"
    )
    r.todos.map(_.file) shouldBe List("models/broken.wv")
    r.files("tests/sub.wv") shouldNotContain "model "
    // The name of a TODO model stays free, and a string keeps its lines
    val warn = r.files("tests/broken.wv")
    warn shouldContain "model broken_2 with { test_severity: 'warn' } = {"
    warn.contains("'a\nb'") || warn.contains("'a\\nb'") shouldBe true
    val events = r.files("tests/raw_events.wv")
    events shouldContain
      "model raw_events_id_not_null = {\n  from raw.events\n  where id is null\n  test _.size should be 0\n}"
    // Names of models and other tests stay free
    events shouldContain "model raw_events_id_not_null_2 = {"
    r.files("tests/m.wv") shouldContain "model m_2 = {"
  }

  test("should convert names that are Wvlet keywords") {
    val r = convert(
      "models/orders.sql" -> "select 1 as id, 2 as add",
      "models/m.sql"      ->
        """with agg as (select id, max(add) as test from {{ ref('orders') }} group by 1)
          |select o.id, a.test, agg.id as model
          |from {{ ref('orders') }} o left join agg a on a.id = o.id left join agg on agg.id = o.id
          |""".stripMargin
    )
    r.todos shouldBe Nil
    r.models shouldBe 2
    r.files("models/m.wv") shouldContain "with `agg` as"
    r.files("models/m.wv") shouldContain "a.test"
  }

  test("should note the parts of models that no other line of the report covers") {
    val r = convert(
      "models/score.py"         -> "def model(dbt, session):\n  return dbt.ref('a')\n",
      "models/customers_v2.sql" -> "select 1 as id",
      "models/schema.yml"       -> """models:
          |  - name: score
          |    description: Scores
          |    config: {post_hook: analyze}
          |  - name: customers
          |    latest_version: 2
          |""".stripMargin
    )
    r.todos.map(_.message) shouldBe List("Python models are not supported")
    notesOf(r) shouldBe
      List(
        "models/score.wv: configs not converted: post_hook",
        "models/score.wv: score: properties not converted: description",
        "models/schema.yml: not converted: customers of models, which no file defines"
      )
  }

  test("should note the configs of packages, and disabled snapshots") {
    val r = DbtImporter.convert(
      ListMap(
        "dbt_project.yml" -> "name: shop\nmodels:\n  dbt_artifacts:\n    +schema: audit\n",
        "snapshots/a.sql" ->
          "{% snapshot a %}\n{{ config(enabled=false) }}\nselect 1\n{% endsnapshot %}",
        "snapshots/b.yml" ->
          "snapshots:\n  - name: b\n    relation: ref('x')\n    columns:\n      - name: id\n        data_tests: [not_null]\n"
      )
    )
    notesOf(r) shouldBe
      List(
        "snapshots/a.wv: the snapshot is disabled (enabled: false), so it isn't converted",
        "dbt_project.yml: not converted: dbt_artifacts of models"
      )
    r.files("snapshots/b.wv") shouldContain
      "-- columns:\n--   - name: id\n--     data_tests: [not_null]"
    r.files(DbtImporter.reportFile) shouldContain "| Snapshots | 0 | 1 |"
  }

  test("should keep the arguments of a data test that isn't converted") {
    val r = convert(
      "models/a.sql"      -> "select 1 as id",
      "models/schema.yml" -> """models:
          |  - name: a
          |    columns:
          |      - name: id
          |        data_tests:
          |          - not_null: {where: id > 0, severity: warn}
          |""".stripMargin
    )
    r.files("tests/a.wv") shouldContain "-- not_null:\n--   where: id > 0\n--   severity: warn"
  }

  test("should convert the decimal column types of seeds") {
    val r = convert(
      "seeds/prices.csv" -> "id,price\n1,1.5\n",
      "seeds/schema.yml" ->
        "seeds:\n  - name: prices\n    config: {column_types: {price: 'numeric(16, 2)'}}\n"
    )
    r.todos shouldBe Nil
    r.files("seeds/prices.wv") shouldContain "[1, '1.5'::decimal[16,2]]"
  }

end DbtImporterTest
