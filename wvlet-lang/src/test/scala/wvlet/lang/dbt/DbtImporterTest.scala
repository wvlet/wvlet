package wvlet.lang.dbt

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
    big shouldContain "amount >= 10"
    val seed = r.files("seeds/raw_orders.wv")
    seed shouldContain "model raw_orders with { materialized: 'table' } = {"
    seed shouldContain "[1, '10'::double, '2024-01-01'::date, null]"
    seed shouldContain "as raw_orders(id, amount, ordered_at, note)"
    r.files.keySet shouldContain "dbt_project.wv"
    r.files.keySet shouldContain DbtImporter.reportFile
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
    r.files("models/c.wv") shouldContain "no model or seed named missing"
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

end DbtImporterTest
