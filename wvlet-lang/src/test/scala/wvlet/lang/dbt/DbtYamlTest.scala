package wvlet.lang.dbt

import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

import scala.collection.immutable.ListMap

class DbtYamlTest extends UniTest:

  test("should read nested mappings and sequences of a schema.yml") {
    val yaml = DbtYaml.parse("""version: 2  # a comment
        |
        |models:
        |  - name: orders
        |    description: "Order #1's table"
        |    columns:
        |      - name: order_id
        |        data_tests:
        |          - unique
        |          - not_null
        |      - name: status
        |        tests:
        |          - accepted_values:
        |              values: ['placed', "shipped", 'it''s']
        |""".stripMargin)
    yaml shouldBe
      ListMap(
        "version" -> 2L,
        "models"  ->
          List(
            ListMap(
              "name"        -> "orders",
              "description" -> "Order #1's table",
              "columns"     ->
                List(
                  ListMap("name" -> "order_id", "data_tests" -> List("unique", "not_null")),
                  ListMap(
                    "name"  -> "status",
                    "tests" ->
                      List(
                        ListMap(
                          "accepted_values" ->
                            ListMap("values" -> List("placed", "shipped", "it's"))
                        )
                      )
                  )
                )
            )
          )
      )
  }

  test("should read a sequence at the same indentation as its key") {
    DbtYaml.parse("""model-paths:
                    |- models
                    |- more
                    |name: x
                    |""".stripMargin) shouldBe
      ListMap("model-paths" -> List("models", "more"), "name" -> "x")
  }

  test("should read scalars, flow mappings, and multi-line flow sequences") {
    DbtYaml.parse("""a: 1.5
                    |b: true
                    |c: ~
                    |d: {x: 1, y: 'two'}
                    |e: [
                    |  1,
                    |  2,
                    |]
                    |f: +materialized
                    |""".stripMargin) shouldBe
      ListMap(
        "a" -> 1.5,
        "b" -> true,
        "c" -> null,
        "d" -> ListMap("x" -> 1L, "y" -> "two"),
        "e" -> List(1L, 2L),
        "f" -> "+materialized"
      )
  }

  test("should read block scalars") {
    DbtYaml.parse("""description: >
                    |  folded
                    |  text
                    |sql: |
                    |  select 1
                    |  from t
                    |next: x
                    |""".stripMargin) shouldBe
      ListMap("description" -> "folded text\n", "sql" -> "select 1\nfrom t\n", "next" -> "x")
  }

  test("should fold multi-line plain and quoted scalars") {
    DbtYaml.parse("""models:
                    |  - name: m
                    |    description: "A long
                    |      description # not a comment"
                    |    note: plain text
                    |      continued
                    |next: x
                    |""".stripMargin) shouldBe
      ListMap(
        "models" ->
          List(
            ListMap(
              "name"        -> "m",
              "description" -> "A long description # not a comment",
              "note"        -> "plain text continued"
            )
          ),
        "next" -> "x"
      )
  }

  test("should reject anchors") {
    intercept[WvletLangException] {
      DbtYaml.parse("""base: &base
                      |  a: 1
                      |other: *base
                      |""".stripMargin)
    }
  }

end DbtYamlTest
