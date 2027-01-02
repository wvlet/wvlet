package wvlet.lang.compiler

import wvlet.lang.api.Span
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.model.plan.ModelDef
import wvlet.lang.model.plan.Relation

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

  /** The words of the text, in lower case */
  def wordsOf(text: String): Set[String] =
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

  private val LineComment = "--[^\n]*".r

  /** The names that the text defines outside of its comments */
  def definitionsIn(text: String): Set[String] =
    Definition
      .findAllMatchIn(LineComment.replaceAllIn(text, ""))
      .map(_.group(1).stripPrefix("`").stripSuffix("`"))
      .toSet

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

  /**
    * Whether `definition` of `unit`, or one stage of that flow, may read a remote file, itself or
    * through the stages and definitions it may use, of the unit and of `others`
    */
  def reachesRemoteFile(
      unit: CompilationUnit,
      definition: ModelDef | FlowDef | Relation,
      stage: Option[String],
      others: List[CompilationUnit]
  ): Boolean =
    val text                    = unit.sourceFile.getContentAsString
    def textOf(s: Span): String = text.slice(s.start, s.end)
    val span                    = definition.span
    val stages                  =
      definition match
        case f: FlowDef =>
          f.stages
            .map { s =>
              s.name.name -> of("", textOf(s.span)).copy(defined = Set(wordsOf(s.name.name)))
            }
        case _ =>
          Nil
    val start = stage
      .flatMap(name => stages.find(_._1 == name))
      .map(_._2)
      .getOrElse(of("", textOf(span)))
    val rest = of(unit.sourceFile.fileName, text.take(span.start) + "\n" + text.drop(span.end))
    closure(List(start), stages.map(_._2) ++ (rest :: others.map(_.names)))(_.mayUse(_)).exists(
      _.readsRemoteFile
    )

  /** Of `units`, those whose definitions `from` may use, itself or through others */
  def reachedFrom(from: CompilationUnit, units: List[CompilationUnit]): Set[CompilationUnit] =
    reachedFrom(List(from), units)

  /** `from`, and those of `units` whose definitions they may use, themselves or through others */
  def reachedFrom(from: List[CompilationUnit], units: List[CompilationUnit]): Set[CompilationUnit] =
    closure(from, units)((known, u) => known.names.mayUse(u.names))

  /** Of `units`, those that may use a definition or a named result of `unit`, or of another user */
  def usersOf(unit: CompilationUnit, units: List[CompilationUnit]): Set[CompilationUnit] =
    closure(List(unit), units)((known, u) =>
      u.names.mayUse(known.names) || known.namedResults.exists(u.readRelations.contains)
    ) - unit

  private def closure[A](start: List[A], units: List[A])(isNext: (A, A) => Boolean): Set[A] =
    val found = scala.collection.mutable.LinkedHashSet.from(start)
    var queue = start
    while queue.nonEmpty do
      val known = queue.head
      val next  = units.filter(u => !found.contains(u) && isNext(known, u))
      found ++= next
      queue = queue.tail ++ next
    found.toSet

end UnitNames
