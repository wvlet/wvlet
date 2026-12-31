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
package wvlet.lang.compiler.lsp

import wvlet.lang.compiler.parser.TokenData
import wvlet.lang.compiler.parser.TokenType
import wvlet.lang.compiler.parser.WvletParser
import wvlet.lang.compiler.parser.WvletToken

/**
  * Where in a query a word is being typed, which decides the order of its completion candidates.
  * Every position offers the same candidates, except that only [[Relation]] has schemas and
  * catalogs: a wrong guess only moves one down the list
  */
private[lsp] enum CompletionPosition:
  /** The text before the word has a broken token, or no rule applies */
  case Unknown

  /** A new statement or query: at the start, after `;` or `{`, and after `concat` */
  case Statement

  /** The name of a table or model to read, as after `from` */
  case Relation

  /** A value, as after `select`, a comma, or an operator */
  case Value

  /**
    * After a complete value or relation
    *
    * @param continuations
    *   the words that continue it
    * @param newLine
    *   whether the word starts a line, where a query operator is more likely than a continuation
    * @param first
    *   the likeliest words: the next ones of an unfinished `if` or `case`, or `as` after an output
    *   column
    */
  case Operator(continuations: Set[String], newLine: Boolean, first: Set[String])

  /** Only these words can follow, or are by far the most likely */
  case Word(words: Set[String])

  import CompletionItemKind as K

  /** Sort the candidates of this position, the most likely first. Columns keep their order */
  def sort(items: List[CompletionItem]): List[CompletionItem] =
    // The sort is stable, so columns stay in the order of their relation
    items.sortBy { i =>
      val name =
        if i.kind == K.Field && this != Unknown then
          ""
        else
          i.label.toLowerCase
      (rank(i), name)
    }

  private def rank(i: CompletionItem): Int =
    val isKeyword                          = i.kind == K.Keyword
    def keyword(words: Set[String])        = isKeyword && words.contains(i.label)
    def firstOf(conditions: Boolean*): Int =
      val k = conditions.indexOf(true)
      if k < 0 then
        conditions.size
      else
        k
    this match
      case Unknown =>
        0
      case Statement =>
        firstOf(
          keyword(CompletionPosition.queryHeads),
          keyword(CompletionPosition.statementHeads),
          CompletionPosition.isRelation(i),
          isKeyword
        )
      case Relation =>
        firstOf(
          CompletionPosition.isRelation(i),
          i.kind == K.Variable,
          i.kind == K.Module,
          // Partial queries, flows, and functions come with the functions of the standard library
          i.kind == K.Struct,
          isKeyword
        )
      case Value =>
        firstOf(
          i.kind == K.Field,
          i.kind == K.Variable,
          i.kind == K.Function && i.detail != "query" && i.detail != "flow",
          keyword(CompletionPosition.valueWords)
        )
      case Operator(continuations, newLine, first) =>
        val operator  = keyword(CompletionPosition.queryOperators)
        val continues = keyword(continuations)
        firstOf(
          keyword(first),
          if newLine then
            operator
          else
            continues
          ,
          if newLine then
            continues
          else
            operator
          ,
          i.detail == "query",
          keyword(CompletionPosition.statementHeads) || keyword(CompletionPosition.queryHeads),
          i.kind == K.Field,
          isKeyword
        )
      case Word(words) =>
        firstOf(keyword(words), i.kind == K.Field, i.kind == K.Variable)
    end match

  end rank

end CompletionPosition

private[lsp] object CompletionPosition:
  import WvletToken.*

  private type Token = TokenData[WvletToken]

  private def words(tokens: WvletToken*): Set[String] = tokens.map(_.str).toSet

  private val queryHeads = words(FROM, SELECT, WITH)

  private val statementHeads =
    words(
      MODEL,
      TYPE,
      DEF,
      VAL,
      FLOW,
      FOR,
      RUN,
      CALL,
      SHOW,
      EXECUTE,
      DESCRIBE,
      EXPLAIN,
      USE,
      IMPORT,
      CREATE,
      DROP,
      TRUNCATE
    ) ++ WvletParser.statementHeadSoftKeywords

  private val joinHeads: Set[WvletToken] = Set(LEFT, RIGHT, FULL, INNER, CROSS)

  // See WvletParser.queryBlockSingle
  private val queryOperators =
    words(
      JOIN,
      ASOF,
      WHERE,
      ADD,
      EXCLUDE,
      RENAME,
      SHIFT,
      GROUP,
      AGG,
      COUNT,
      PIVOT,
      UNPIVOT,
      SELECT,
      LIMIT,
      ORDER,
      TEST,
      DESCRIBE,
      SAMPLE,
      CONCAT,
      INTERSECT,
      EXCEPT,
      DEDUP,
      DEBUG,
      SAVE,
      APPEND
    ) ++ joinHeads.map(_.str) + WvletParser.applyKeyword

  private val valueWords = words(CASE, IF, NOT, EXISTS, NULL, TRUE, FALSE, MAP, DISTINCT)

  private val valueContinuations = words(AS, AND, OR, NOT, IS, IN, LIKE, BETWEEN, OVER, ESCAPE)

  /** Tokens whose operands the following tokens are, up to the next of them */
  private val operatorTokens: Set[WvletToken] = Set(
    FROM,
    JOIN,
    ON,
    WHERE,
    ADD,
    EXCLUDE,
    RENAME,
    SHIFT,
    GROUP,
    AGG,
    PIVOT,
    UNPIVOT,
    SELECT,
    LIMIT,
    ORDER,
    TEST,
    SAMPLE,
    INTERSECT,
    EXCEPT,
    VAL,
    DEF,
    MODEL,
    TYPE,
    FLOW
  )

  /** Keywords that complete a value or an operator by themselves */
  private val completeWords: Set[WvletToken] = Set(
    NULL,
    TRUE,
    FALSE,
    END,
    COUNT,
    DEDUP,
    DEBUG,
    DESCRIBE,
    ASC,
    DESC,
    FIRST,
    LAST,
    THIS
  )

  def isRelation(i: CompletionItem): Boolean =
    i.kind == CompletionItemKind.Class ||
      (i.kind == CompletionItemKind.Struct && i.detail == "table")

  /** The position of the word that starts at `offset` */
  def at(content: String, offset: Int): CompletionPosition =
    val text   = content.substring(0, offset)
    val tokens = MemberReceiver.tryScan(text)
    if tokens.isEmpty then
      Unknown
    else if tokens.exists(_.isEmpty) then
      Statement
    else
      positionAfter(text, tokens.get)

  private def positionAfter(text: String, tokens: IndexedSeq[Token]): CompletionPosition =
    val last                                = tokens.size - 1
    def tokenAt(i: Int): Option[WvletToken] = tokens.lift(i).map(_.token)
    val previous                            = tokenAt(last - 1)
    tokens(last).token match
      case _ if isName(tokens, last) =>
        afterOperand(text, tokens)
      case SEMICOLON | L_BRACE | CONCAT =>
        Statement
      case FROM | JOIN | INTERSECT | EXCEPT =>
        Relation
      case ALL if previous.exists(t => t == INTERSECT || t == EXCEPT) =>
        Relation
      case LEFT | RIGHT if previous.contains(TO) =>
        Value
      case t if joinHeads.contains(t) || t == ASOF =>
        Word(words(JOIN))
      case DESCRIBE if previous.forall(t => t == SEMICOLON || t == L_BRACE) =>
        Relation
      case EXPLAIN =>
        Statement
      case SAVE =>
        Word(words(TO, AS))
      case APPEND =>
        Word(words(TO))
      case TO if previous.exists(t => t == SAVE || t == APPEND) =>
        Relation
      case L_PAREN if previous.exists(t => t == FROM || t == JOIN) =>
        // A query in parentheses
        Statement
      case GROUP | ORDER | PARTITION =>
        Word(words(BY))
      case PIVOT =>
        Word(words(ON))
      case CASE =>
        Word(words(WHEN))
      case IS =>
        Word(words(NULL, NOT))
      case AS =>
        // A new name
        Unknown
      case PIPE =>
        Operator(Set.empty, newLine = true, Set.empty)
      case EQ if enclosing(tokens, last)._1.contains(MODEL) =>
        Statement
      case COMMA =>
        if enclosing(tokens, last - 1)._1.contains(FROM) then
          Relation
        else
          Value
      case STAR if previous.exists(t => t == SELECT || t == COMMA || t == DOT || t == L_PAREN) =>
        afterOperand(text, tokens)
      case t
          if t.isIdentifier || t.tokenType == TokenType.Literal || t == UNDERSCORE ||
            t == R_PAREN || t == R_BRACKET || t == R_BRACE || completeWords.contains(t) =>
        afterOperand(text, tokens)
      case _ =>
        Value
    end match

  end positionAfter

  private def afterOperand(text: String, tokens: IndexedSeq[Token]): CompletionPosition =
    val last                 = tokens(tokens.size - 1)
    val newLine              = text.substring(last.offset + last.length).contains('\n')
    val (operator, branches) = enclosing(tokens, tokens.size - 1)
    val continuations        =
      operator match
        case Some(FROM | INTERSECT | EXCEPT) =>
          words(AS)
        case Some(JOIN) =>
          words(AS, ON)
        case Some(ORDER) =>
          words(ASC, DESC, NULLS, FIRST, LAST)
        case Some(TEST) =>
          words(SHOULD, BE, CONTAIN) ++ valueContinuations
        case _ =>
          valueContinuations
    val first =
      operator match
        case Some(SELECT | ADD | AGG) if branches.isEmpty && !newLine =>
          words(AS)
        case _ =>
          branches
    operator match
      case Some(VAL | DEF | TYPE | MODEL | FLOW) if newLine && branches.isEmpty =>
        // The definition is complete
        Statement
      case _ =>
        Operator(continuations, newLine, first)

  /**
    * The operator that the token at `end` belongs to, unless brackets or braces are opened in
    * between, and the next words of an `if` or `case` that is not finished yet
    */
  private def enclosing(tokens: IndexedSeq[Token], end: Int): (Option[WvletToken], Set[String]) =
    var branches: Option[Set[String]] = None
    var i                             = end
    while i >= 0 do
      val t = tokens(i)
      if MemberReceiver.isCloser(t.token) then
        i = MemberReceiver.openerOf(tokens, i)
      else if MemberReceiver.isOpener(t.token) || t.token == SEMICOLON then
        return (None, branches.getOrElse(Set.empty))
      else if operatorTokens.contains(t.token) && !isName(tokens, i) then
        return (Some(t.token), branches.getOrElse(Set.empty))
      else if branches.isEmpty then
        t.token match
          case CASE =>
            branches = Some(words(WHEN))
          case WHEN | IF =>
            branches = Some(words(THEN))
          case THEN =>
            branches = Some(branchesAfterThen(tokens, i))
          case ELSE | END =>
            branches = Some(Set.empty)
          case _ =>
      i -= 1
    (None, branches.getOrElse(Set.empty))

  end enclosing

  /**
    * Whether the keyword at `i` is used as a name, such as a column named `flow`, a member
    * (`t.type`) or an alias (`as order`)
    */
  private def isName(tokens: IndexedSeq[Token], i: Int): Boolean =
    val token = tokens(i).token
    i > 0 && token.isKeyword && (
      tokens(i - 1).token match
        case DOT | AS =>
          true
        case SEMICOLON | PIPE | L_BRACE | RUN =>
          false
        case p =>
          token.isNonReservedKeyword && !MemberReceiver.isCloser(p) &&
          (p.isOperator || p.isKeyword) && !completeWords.contains(p) && !isName(tokens, i - 1)
    )

  /** After the result of a `then`, a `case` can also have another `when` */
  private def branchesAfterThen(tokens: IndexedSeq[Token], thenIndex: Int): Set[String] =
    val head = tokens
      .take(thenIndex)
      .reverseIterator
      .map(_.token)
      .find(t => t == IF || t == WHEN || operatorTokens.contains(t))
    if head.contains(WHEN) then
      words(WHEN, ELSE)
    else
      words(ELSE)

end CompletionPosition
