package wvlet.lang.compiler.parser

/** Mistakes that have a known fix. Used only for the message of an error */
object KnownMistakes:

  // Operators of other languages
  private val operators = Map("==" -> "=", "===" -> "=", "!==" -> "!=", "&&" -> "and")

  private val wvletOperators = operators ++ Map("<>" -> "!=", "||" -> "or", "//" -> "div")

  // Words that start a statement, and words that go on with a query
  private val wvletStatements = List(
    "from",
    "select",
    "with",
    "model",
    "type",
    "import",
    "show",
    "save",
    "append",
    "delete",
    "describe",
    "test",
    "execute",
    "explain",
    "create",
    "drop"
  )

  private val wvletOperatorWords = List(
    "from",
    "select",
    "where",
    "add",
    "exclude",
    "rename",
    "shift",
    "group",
    "agg",
    "order",
    "limit",
    "join",
    "left",
    "right",
    "inner",
    "cross",
    "pivot",
    "unpivot",
    "sample",
    "concat",
    "intersect",
    "except",
    "dedup",
    "describe",
    "test",
    "debug",
    "count",
    "save",
    "append",
    "delete"
  )

  private val sqlStatements = List(
    "select",
    "with",
    "insert",
    "update",
    "delete",
    "create",
    "drop",
    "alter",
    "values",
    "explain",
    "describe",
    "show"
  )

  private val sqlClauses = List(
    "from",
    "where",
    "group",
    "having",
    "order",
    "limit",
    "offset",
    "join",
    "left",
    "right",
    "inner",
    "cross",
    "union",
    "intersect",
    "except",
    "window",
    "qualify"
  )

  // Words that go on with a value or a condition. Before them, a value is missing
  private val connectives = Set(
    "and",
    "as",
    "between",
    "by",
    "else",
    "end",
    "in",
    "is",
    "like",
    "not",
    "on",
    "or",
    "then",
    "using",
    "when"
  )

  /** Whether `word` goes on with a value or a condition, so that it is hardly meant as a name */
  def isConnective(word: String): Boolean = connectives.contains(word.toLowerCase)

  // `a =-1` is read as one symbol
  private def minusHint(symbol: String): Option[String] = Some(symbol.stripSuffix("-"))
    .filter(_ != symbol)
    .map(o => wvletOperators.getOrElse(o, o))
    .filter(Set("=", "!=", "<>", "<=", ">", ">=", "+", "*", "/").contains)
    .map(o => s"write '${o} -', with a space")

  /** What to write in SQL instead of `symbol`, an operator of another language */
  def sqlOperatorHint(symbol: String): Option[String] = operators
    .get(symbol)
    .map(o => s"write '${o.toUpperCase}'")

  /** What to write in Wvlet instead of `symbol`, an operator of another language or SQL */
  def wvletOperatorHint(symbol: String): Option[String] = wvletOperators
    .get(symbol)
    .map {
      case "div" =>
        "write 'a.div(b)' for the integer quotient"
      case "or" =>
        "write 'or' for conditions, or '+' to join text"
      case o =>
        s"write '${o}'"
    }
    .orElse(minusHint(symbol))

  /** What to write for `word`, an operator of SQL or another language that Wvlet doesn't have */
  def wvletStepHint(word: String, hasOperand: Boolean): Option[String] =
    word.toLowerCase match
      case "union" =>
        Some("use 'concat { ... }', and 'dedup' after it to remove duplicate rows")
      case "sort" if hasOperand =>
        Some("use 'order by'")
      case "filter" if hasOperand =>
        Some("use 'where'")
      case _ =>
        None

  /** The keyword of Wvlet that `word`, at the start of a statement or after one, misspells */
  def wvletWordFor(word: String, startsStatement: Boolean): Option[String] = closest(
    word,
    if startsStatement then
      wvletStatements
    else
      wvletOperatorWords
  )

  /** The keyword of SQL that `word`, at the start of a statement or after one, misspells */
  def sqlWordFor(word: String, startsStatement: Boolean): Option[String] = closest(
    word,
    if startsStatement then
      sqlStatements
    else
      sqlClauses
  )

  /** One wrong, missing, extra, or swapped letter, or two in a long word. None if it's not clear */
  private def closest(word: String, words: List[String]): Option[String] =
    val w       = word.toLowerCase
    val allowed =
      if w.length <= 5 then
        1
      else
        2
    if w.length < 3 || words.contains(w) then
      None
    else
      val near = words.map(c => c -> distance(w, c)).filter((_, d) => d <= allowed)
      near.map(_._2).minOption.map(best => near.filter(_._2 == best)) match
        case Some(List((only, _))) =>
          Some(only)
        case _ =>
          None

  /** The edit distance, where swapping two neighbors counts as one edit */
  private def distance(a: String, b: String): Int =
    val d =
      Array.tabulate(a.length + 1, b.length + 1)((i, j) =>
        if i == 0 then
          j
        else if j == 0 then
          i
        else
          0
      )
    for
      i <- 1 to a.length
      j <- 1 to b.length
    do
      val same =
        if a(i - 1) == b(j - 1) then
          0
        else
          1
      d(i)(j) = (d(i - 1)(j) + 1).min(d(i)(j - 1) + 1).min(d(i - 1)(j - 1) + same)
      if i > 1 && j > 1 && a(i - 1) == b(j - 2) && a(i - 2) == b(j - 1) then
        d(i)(j) = d(i)(j).min(d(i - 2)(j - 2) + 1)
    d(a.length)(b.length)

end KnownMistakes
