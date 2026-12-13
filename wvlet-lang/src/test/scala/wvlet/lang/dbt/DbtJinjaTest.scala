package wvlet.lang.dbt

import wvlet.uni.test.UniTest

class DbtJinjaTest extends UniTest:

  private def render(template: String, vars: (String, Any)*): String =
    val env = DbtJinja.Env(None)
    vars.foreach((k, v) => env.set(k, v))
    DbtJinja.render(DbtJinja.parse(template), env)

  test("should render expressions, comments, and whitespace control") {
    render("a {{ 1 + 2 }} {# hidden #}b") shouldBe "a 3 b"
    render("x  {{- 'y' -}}  z") shouldBe "xyz"
    render("{{ 'a' ~ 1 }}, {{ [1, 'b'] }}, {{ none }}, {{ true }}") shouldBe
      "a1, [1, 'b'], None, True"
  }

  test("should render if, for, and set") {
    render(
      "{% set xs = ['a', 'b', 'c'] %}{% for x in xs %}{{ x | upper }}{% if not loop.last %},{% endif %}{% endfor %}"
    ) shouldBe "A,B,C"
    render("{% if n > 1 %}big{% elif n == 1 %}one{% else %}none{% endif %}", "n" -> 1L) shouldBe
      "one"
    render(
      "{% for k, v in d.items() %}{{ k }}={{ v }};{% endfor %}",
      "d" -> Map("a" -> 1L)
    ) shouldBe "a=1;"
    render("{{ x | default('d') }} {{ 'p' if x is defined else 'q' }}") shouldBe "d q"
  }

  test("should expand macros with positional, keyword, and default arguments") {
    render(
      """{% macro cents(col, scale=2) -%}({{ col }} / 100)::numeric(16, {{ scale }}){%- endmacro %}{{ cents('amount') }} {{ cents('x', scale=4) }}"""
    ) shouldBe "(amount / 100)::numeric(16, 2) (x / 100)::numeric(16, 4)"
  }

  test("should report unsupported constructs with their lines") {
    val e = intercept[DbtUnsupportedException] {
      render("select\n  {{ adapter.get_columns_in_relation('t') }}")
    }
    e.line shouldBe 2
    e.construct shouldContain "adapter"

    intercept[DbtUnsupportedException] {
      render("{% call statement('x') %}select 1{% endcall %}")
    }.construct shouldContain "call"

    intercept[DbtUnsupportedException] {
      render("{% if x %}never closed")
    }
  }

  test("should keep tag-like text inside strings") {
    render("{{ '}}' }}{{ \"%}\" }}") shouldBe "}}%}"
  }

end DbtJinjaTest
