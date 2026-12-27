package wvlet.lang.cli

/** Rows of a CSV result, in a form that is equal for dbt and Wvlet */
object DbtRows:

  /**
    * The header and then the rows in any order, without the trailing zeros of decimals, which dbt
    * and Wvlet print differently
    */
  def normalize(csv: String): List[String] =
    val lines =
      csv
        .trim
        .linesIterator
        .map(
          _.split(",", -1)
            .map { v =>
              if v.matches("-?[0-9]+\\.[0-9]+") then
                BigDecimal(v).bigDecimal.stripTrailingZeros.toPlainString
              else
                v
            }
            .mkString(",")
        )
        .toList
    lines.take(1) ++ lines.drop(1).sorted

end DbtRows
