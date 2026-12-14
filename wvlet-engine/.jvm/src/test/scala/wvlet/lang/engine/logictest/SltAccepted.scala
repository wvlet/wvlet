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
package wvlet.lang.engine.logictest

/**
  * Differences between a corpus's files and the engine that don't fail the suite. Entries are added
  * only with the maintainer's approval, and each has a ceiling that only goes down
  */
object SltAccepted:
  /** `matches` must be narrow: it hides every other difference it matches */
  case class Entry(name: String, why: String, matches: SltResult => Boolean)

  val sqlite: List[Entry] = List(
    Entry(
      "the file follows another rule",
      "SQLite divides integers as integers (by zero to NULL) in 64 bits, and DataFusion gives " +
        "NULLIF a common type. DuckDB returns the engine's rows, and the file's under those " +
        "rules: SltRunner checks both",
      _.outcome match
        case SltOutcome.OnlyFileDiffers(_, rule) =>
          rule.isDefined
        case _ =>
          false
    ),
    Entry(
      "the file follows both rules in one query",
      "It divides integers as integers, and what NULLIF made a double as doubles. DuckDB has no " +
        "setting for both. Each value was computed by hand",
      onlyFile(
        "random/expr/slt_good_11.slt:35245" ->
          "expected [-21 -41.952380952381], but got [-21 -41.24329004329]",
        "random/expr/slt_good_112.slt:38673" ->
          "expected [82.210526315789], but got [83.013157894737]",
        "random/expr/slt_good_115.slt:32414" ->
          "expected [0 2.416666666667], but got [0.864197530864 2.416666666667]",
        "random/expr/slt_good_53.slt:41773" ->
          "expected [-0.928571428571], but got [-1.848571428571]",
        "random/expr/slt_good_70.slt:17044" ->
          "expected [-1134.268656716418], but got [-1133.262159541277]",
        "random/expr/slt_good_75.slt:27062" ->
          "expected [-0.815217391304], but got [-1.165866741954]",
        "random/expr/slt_good_93.slt:30540" ->
          "expected [76.370967741935 65], but got [76.370967741935 64.714285714286]"
      )
    ),
    Entry(
      "a cast to integer truncates in the file",
      "CAST(44.51 AS INTEGER) is 44 in SQLite, and 45 in DuckDB and the engine",
      onlyFile("random/expr/slt_good_14.slt:50056" -> "expected [1141], but got [1167]")
    ),
    Entry(
      "FLOAT8 is an unknown type",
      "wvlet-correctness-float8-is-an-unknown-type: the values are right, the column is untyped",
      r =>
        otherClass(r) && r.sql.toUpperCase.contains("FLOAT8") &&
          r.outcome.detail.endsWith(". Unlike DuckDB: double is untyped")
    ),
    Entry(
      "INT overflow",
      "wvlet-correctness-int32-overflow: DuckDB fails, the engine widens as SQLite does",
      r => otherClass(r) && r.outcome.detail.contains("Overflow in multiplication of INT32")
    ),
    Entry(
      "-0.0 is not 0",
      "wvlet-correctness-negative-zero-equality",
      wrong(
        "random/expr/slt_good_61.slt:21617"   -> "expected [-40], but got [NULL]",
        "random/expr/slt_good_89.slt:41011"   -> "expected [NULL], but got [29]",
        "random/groupby/slt_good_7.slt:61460" -> "expected [-81 NULL], but got [-81 0]"
      )
    )
  )

  val all: List[Entry] = sqlite

  /** One query of one result, which is DuckDB's too */
  private def onlyFile(places: (String, String)*): SltResult => Boolean =
    val expected = places.toMap
    r =>
      expected.get(s"${r.file}:${r.line}").exists(m => r.outcome == SltOutcome.OnlyFileDiffers(m))

  /** One query of one wrong result */
  private def wrong(places: (String, String)*): SltResult => Boolean =
    val expected = places.toMap
    r =>
      expected
        .get(s"${r.file}:${r.line}")
        .exists(m => r.outcome == SltOutcome.Differs(s"${m}; DuckDB agrees with the file"))

  private def otherClass(r: SltResult): Boolean =
    r.outcome match
      case _: SltOutcome.OtherClass =>
        true
      case _ =>
        false

  def reasonOf(r: SltResult): Option[String] =
    if SltReport.fails(r.outcome) then
      all.find(_.matches(r)).map(_.name).orElse(SltKnown.causeOf(r))
    else
      None

end SltAccepted
