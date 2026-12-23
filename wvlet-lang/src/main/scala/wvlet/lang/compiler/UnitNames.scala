package wvlet.lang.compiler

/**
  * The names that a unit's text holds, in lower case, to tell which units a query may use without
  * typing them. They come from the text, not the plan, and may hold too many names (words of
  * comments and strings), never too few
  *
  * @param defined
  *   names that follow a defining keyword, each as its words, and the file's own name
  * @param words
  *   every word of the text
  * @param readsRemoteFile
  *   whether a string of the text starts with a URL scheme
  */
private[compiler] case class UnitNames(
    defined: Set[Set[String]],
    words: Set[String],
    readsRemoteFile: Boolean
):
  /** Whether this unit may use a definition of `other` */
  def mayUse(other: UnitNames): Boolean = other.defined.exists(_.subsetOf(words))

private[compiler] object UnitNames:
  private val RemotePath = """['"`][A-Za-z][A-Za-z0-9+.-]*://""".r
  private val Definition =
    """(?i)\b(?:model|type|trait|flow|val|def|extend|function|table|view)\s+(`[^`]+`|[\w$.\x{80}-\x{10FFFF}]+)"""
      .r

  private def isWordPart(c: Char): Boolean =
    c.isLetterOrDigit || c == '_' || c == '$' || c.isSurrogate

  private def wordsOf(text: String): Set[String] =
    val words = Set.newBuilder[String]
    var start = 0
    while start < text.length do
      var end = start
      while end < text.length && isWordPart(text.charAt(end)) do
        end += 1
      if end > start then
        words += text.substring(start, end).toLowerCase
      start = end + 1
    words.result()

  def of(fileName: String, text: String): UnitNames = UnitNames(
    (Definition.findAllMatchIn(text).map(m => wordsOf(m.group(1))) ++ Iterator(wordsOf(fileName)))
      .filter(_.nonEmpty)
      .toSet,
    wordsOf(text),
    RemotePath.findFirstIn(text).isDefined
  )

  /**
    * Of `units`, those that read a remote file, themselves or through a unit whose definitions they
    * may use
    */
  def readingRemoteFiles(units: List[CompilationUnit]): Set[CompilationUnit] =
    closure(units.filter(_.names.readsRemoteFile), units)((known, u) => u.names.mayUse(known.names))

  /** Of `units`, those whose definitions `from` may use, itself or through others */
  def reachedFrom(from: CompilationUnit, units: List[CompilationUnit]): Set[CompilationUnit] =
    closure(List(from), units)((known, u) => known.names.mayUse(u.names))

  private def closure(start: List[CompilationUnit], units: List[CompilationUnit])(
      isNext: (CompilationUnit, CompilationUnit) => Boolean
  ): Set[CompilationUnit] =
    val found = scala.collection.mutable.LinkedHashSet.from(start)
    var queue = start
    while queue.nonEmpty do
      val known = queue.head
      val next  = units.filter(u => !found.contains(u) && isNext(known, u))
      found ++= next
      queue = queue.tail ++ next
    found.toSet

end UnitNames
