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
package wvlet.lang.api.search

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException

import scala.collection.mutable.ArrayBuffer

/**
  * A term of a phrase
  *
  * @param offset
  *   its distance from the phrase's start, in positions
  * @param isPrefix
  *   matches every term that starts with `text`
  */
case class PhraseTerm(text: String, offset: Int, isPrefix: Boolean = false)

/** What a row must have to match a query */
enum SearchNode:
  /**
    * The terms next to each other in one of the fields
    *
    * @param id
    *   index in [[SearchQuery.phrases]]
    * @param terms
    *   in the order of their offsets, the first of which is 0
    * @param fields
    *   indexes of the fields to look in, ascending. Nothing matches when it is empty
    */
  case Phrase(id: Int, terms: List[PhraseTerm], fields: List[Int])
  case And(nodes: List[SearchNode])
  case Or(nodes: List[SearchNode])
  case Not(node: SearchNode, excluded: SearchNode)

/**
  * A parsed search query
  *
  * @param fields
  *   the names of the searched columns
  * @param root
  *   None when the query has no words, such as `''` or `'&'`. Then no row matches
  */
case class SearchQuery(
    analyzer: TextAnalyzer,
    fields: IndexedSeq[String],
    root: Option[SearchNode]
):
  /** All phrases, in the order they are written */
  val phrases: IndexedSeq[SearchNode.Phrase] =
    val found                           = ArrayBuffer.empty[SearchNode.Phrase]
    def collect(node: SearchNode): Unit =
      node match
        case p: SearchNode.Phrase =>
          found += p
        case SearchNode.And(nodes) =>
          nodes.foreach(collect)
        case SearchNode.Or(nodes) =>
          nodes.foreach(collect)
        case SearchNode.Not(node, excluded) =>
          collect(node)
          collect(excluded)
    root.foreach(collect)
    found.sortBy(_.id).toIndexedSeq

  /** The phrases that add to a row's score: those that aren't excluded by a NOT. By phrase id */
  val isScored: IndexedSeq[Boolean] =
    val scored                       = Array.fill(phrases.size)(false)
    def mark(node: SearchNode): Unit =
      node match
        case p: SearchNode.Phrase =>
          scored(p.id) = true
        case SearchNode.And(nodes) =>
          nodes.foreach(mark)
        case SearchNode.Or(nodes) =>
          nodes.foreach(mark)
        case SearchNode.Not(node, _) =>
          mark(node)
    root.foreach(mark)
    scored.toIndexedSeq

end SearchQuery

object SearchQuery:
  /** Deeper parentheses are an error, as every level takes stack */
  final val MaxDepth = 256

  /**
    * Parses a query:
    *   - `columnar engine`: rows with both words, in any place
    *   - `"columnar engine"`: the words next to each other
    *   - `colum*`, `"columnar eng"*`: words that start so
    *   - `a AND b`, `a OR b`, `a NOT b`: in capitals. From the tightest: words side by side, NOT,
    *     AND, OR
    *   - `title: engine`, `title: (a OR b)`: only in that column
    *
    * Punctuation separates words, and words that it joins, such as `log-structured`, are a phrase.
    *
    * @param fields
    *   the names of the searched columns, matched ignoring case
    */
  def parse(
      query: String,
      fields: Seq[String],
      analyzer: TextAnalyzer = TextAnalyzer.default
  ): SearchQuery = SearchQuery(
    analyzer,
    fields.toIndexedSeq,
    SearchQueryParser(query, fields.toIndexedSeq, analyzer).parse()
  )

  /** Parses a query for one text, which stands for every column that the query names */
  def parseForText(query: String, analyzer: TextAnalyzer = TextAnalyzer.default): SearchQuery =
    val fields = IndexedSeq("text")
    SearchQuery(
      analyzer,
      fields,
      SearchQueryParser(query, fields, analyzer, ignoresFieldNames = true).parse()
    )

end SearchQuery

private class SearchQueryParser(
    query: String,
    fields: IndexedSeq[String],
    analyzer: TextAnalyzer,
    ignoresFieldNames: Boolean = false
):
  import SearchNode.*

  private enum Token:
    case Text(text: String, isQuoted: Boolean, isPrefix: Boolean)
    case Open,
      Close,
      Colon,
      End

  private val tokenizer = analyzer.newTokenizer()

  // The current token, its place, and where the next one starts
  private var token: Token = Token.End
  private var tokenStart   = 0
  private var nextStart    = 0
  private var phraseCount  = 0
  private var depth        = 0

  def parse(): Option[SearchNode] =
    advance()
    if token == Token.End then
      None
    else
      val node = parseOr(fields.indices.toList)
      token match
        case Token.End =>
          node.map(numberPhrases)
        case _ =>
          // Only a parenthesis or a colon stops parseOr
          throw unexpected()

  // Phrases are numbered as they are read. Those that were left out leave gaps
  private def numberPhrases(root: SearchNode): SearchNode =
    def idsOf(node: SearchNode): List[Int] =
      node match
        case p: Phrase =>
          List(p.id)
        case And(nodes) =>
          nodes.flatMap(idsOf)
        case Or(nodes) =>
          nodes.flatMap(idsOf)
        case Not(node, excluded) =>
          idsOf(node) ++ idsOf(excluded)
    val newIds                               = idsOf(root).sorted.zipWithIndex.toMap
    def number(node: SearchNode): SearchNode =
      node match
        case Phrase(id, terms, fields) =>
          Phrase(newIds(id), terms, fields)
        case And(nodes) =>
          And(nodes.map(number))
        case Or(nodes) =>
          Or(nodes.map(number))
        case Not(node, excluded) =>
          Not(number(node), number(excluded))
    number(root)

  private def error(message: String, at: Int = tokenStart): WvletLangException = StatusCode
    .SYNTAX_ERROR
    .newException(s"Invalid search query at character ${at + 1}: ${message}: ${query}")

  private def unexpected(): WvletLangException =
    token match
      case Token.Open =>
        error("Unexpected '('")
      case Token.Close =>
        error("')' has no matching '('")
      case Token.Colon =>
        error("':' must follow a column name. Quote text that has a colon")
      case Token.End =>
        error("A word is missing at the end")
      case Token.Text(text, _, _) =>
        error(s"${text} must stand between two words. Quote it to search for the word")

  private def isSpace(c: Char): Boolean = c <= ' ' || c == '\u00a0' || c == '\u3000'

  private def isSpecial(c: Char): Boolean = c == '"' || c == '(' || c == ')' || c == ':' || c == '*'

  private def advance(): Unit =
    val n = query.length
    var i = nextStart
    while i < n && isSpace(query.charAt(i)) do
      i += 1
    tokenStart = i
    if i == n then
      token = Token.End
    else
      query.charAt(i) match
        case '(' =>
          token = Token.Open
          i += 1
        case ')' =>
          token = Token.Close
          i += 1
        case ':' =>
          token = Token.Colon
          i += 1
        case '*' =>
          throw error("'*' must follow the start of a word")
        case '"' =>
          val text = StringBuilder()
          i += 1
          var isClosed = false
          while !isClosed do
            if i >= n then
              throw error("The quote is not closed")
            else if query.charAt(i) != '"' then
              text.append(query.charAt(i))
              i += 1
            else if i + 1 < n && query.charAt(i + 1) == '"' then
              text.append('"')
              i += 2
            else
              i += 1
              isClosed = true
          i = readText(text.result(), isQuoted = true, i)
        case _ =>
          while i < n && !isSpace(query.charAt(i)) && !isSpecial(query.charAt(i)) do
            i += 1
          val text = query.substring(tokenStart, i)
          if isExclusion(text, i) then
            throw error("Use NOT to exclude words. Quote a word that starts with '-'")
          i = readText(text, isQuoted = false, i)
    end if
    nextStart = i

  end advance

  // `-word`, `-"some words"`, and `-(a OR b)`, but not the punctuation of `a - b` and `a -> b`
  private def isExclusion(text: String, end: Int): Boolean =
    text.charAt(0) == '-' && (
      hasWord(text) || (text.length == 1 && end < query.length && "\"(".contains(query.charAt(end)))
    )

  private def hasWord(text: String): Boolean =
    var i     = 0
    var found = false
    while !found && i < text.length do
      val c = text.codePointAt(i)
      found = UnicodeTable.classOf(c) != UnicodeTable.Separator
      i += Character.charCount(c)
    found

  private def readText(text: String, isQuoted: Boolean, end: Int): Int =
    val isPrefix = end < query.length && query.charAt(end) == '*'
    token = Token.Text(text, isQuoted, isPrefix)
    if isPrefix then
      if end + 1 < query.length && !isSpace(query.charAt(end + 1)) && query.charAt(end + 1) != ')'
      then
        throw error("'*' must be at the end of a word", end)
      end + 1
    else
      end

  private def isOperator(name: String): Boolean =
    token match
      case Token.Text(text, false, false) =>
        text == name
      case _ =>
        false

  private def isAnyOperator: Boolean = isOperator("AND") || isOperator("OR") || isOperator("NOT")

  private def join(nodes: List[SearchNode], f: List[SearchNode] => SearchNode): Option[SearchNode] =
    nodes match
      case Nil =>
        None
      case node :: Nil =>
        Some(node)
      case _ =>
        Some(f(nodes))

  // A node without words, such as `&`, is None, and is left out of the operators around it
  private def parseOr(in: List[Int]): Option[SearchNode] =
    val nodes = List.newBuilder[SearchNode]
    nodes ++= parseAnd(in)
    while isOperator("OR") do
      advance()
      nodes ++= parseAnd(in)
    join(nodes.result(), Or(_))

  // `a NOT b AND c` has the rows and scores of `(a AND c) NOT b`. So a chain of operators is one
  // node, however long it is
  private def parseAnd(in: List[Int]): Option[SearchNode] =
    val required = List.newBuilder[SearchNode]
    val excluded = List.newBuilder[SearchNode]
    required ++= parseWords(in)
    while isOperator("AND") || isOperator("NOT") do
      if isOperator("AND") then
        advance()
      // `a AND NOT b` is `a NOT b`
      if isOperator("NOT") then
        advance()
        excluded ++= parseWords(in)
      else
        required ++= parseWords(in)
    // Rows without the excluded words are not a match by themselves
    join(required.result(), And(_)).map { node =>
      join(excluded.result(), Or(_)).map(Not(node, _)).getOrElse(node)
    }

  // Words and parentheses side by side
  private def parseWords(in: List[Int]): Option[SearchNode] =
    val nodes = List.newBuilder[SearchNode]
    nodes ++= parseOne(in)
    def continues: Boolean =
      token match
        case Token.Open =>
          true
        case _: Token.Text =>
          !isAnyOperator
        case _ =>
          false
    while continues do
      nodes ++= parseOne(in)
    join(nodes.result(), And(_))

  private def parseOne(in: List[Int]): Option[SearchNode] =
    token match
      case Token.Open =>
        parseGroup(in)
      case Token.Text(text, isQuoted, isPrefix) =>
        val start      = tokenStart
        val isReserved = isAnyOperator
        val operator   = token
        advance()
        if token == Token.Colon && !isPrefix then
          val field = fieldOf(text, start)
          advance()
          val fields = in.filter(_ == field)
          token match
            case Token.Open =>
              parseGroup(fields)
            case Token.Text(text, _, isPrefix) if !isAnyOperator =>
              advance()
              if token == Token.Colon then
                throw unexpected()
              phrase(text, isPrefix, fields)
            case _ =>
              throw unexpected()
        else if isReserved then
          token = operator
          tokenStart = start
          throw unexpected()
        else
          phrase(text, isPrefix, in)
      case _ =>
        throw unexpected()

  private def parseGroup(in: List[Int]): Option[SearchNode] =
    val start = tokenStart
    depth += 1
    if depth > SearchQuery.MaxDepth then
      throw error(s"Parentheses are nested deeper than ${SearchQuery.MaxDepth} levels")
    advance()
    val node = parseOr(in)
    token match
      case Token.Close =>
        advance()
      case Token.End =>
        throw error("'(' is not closed", start)
      case _ =>
        throw unexpected()
    depth -= 1
    node

  private def fieldOf(name: String, at: Int): Int =
    val exact = fields.indexOf(name)
    val field =
      if ignoresFieldNames then
        0
      else if exact >= 0 then
        exact
      else
        fields.indexWhere(_.equalsIgnoreCase(name))
    if field < 0 then
      throw StatusCode
        .COLUMN_NOT_FOUND
        .newException(
          s"Invalid search query at character ${at +
              1}: '${name}' is not one of the searched columns (${fields.mkString(
              ", "
            )}). Quote text that has a colon: ${query}"
        )
    field

  private def phrase(text: String, isPrefix: Boolean, in: List[Int]): Option[SearchNode] =
    val terms             = List.newBuilder[PhraseTerm]
    var last              = Option.empty[PhraseTerm]
    var isLastPrefix      = false
    val add: TermConsumer =
      (chars, length, position, _, _) =>
        if !tokenizer.isCovered then
          terms ++= last
          last = Some(PhraseTerm(String(chars, 0, length), position, tokenizer.isShortRun))
          isLastPrefix = isPrefix && tokenizer.isWord
        else
          // The run goes on to the end of a gram, which matches the text after it too
          isLastPrefix = false
    tokenizer.tokenize(text, add)
    last.map { term =>
      terms += (
        if isLastPrefix then
          term.copy(isPrefix = true)
        else
          term
      )
      val node = Phrase(phraseCount, terms.result(), in)
      phraseCount += 1
      node
    }

end SearchQueryParser
