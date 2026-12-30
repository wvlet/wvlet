package wvlet.lang.compiler.parser

trait TokenTypeInfo[Token]:
  def empty: Token
  def errorToken: Token
  def eofToken: Token
  def identifier: Token

  /** Operator characters that are no operator of the language, such as `==` */
  def unknownSymbol: Token
  def keywordsAndSymbols: KeywordTable[Token]

  /** Whether `Select` is the keyword `select` */
  def ignoresKeywordCase: Boolean = false

  def integerLiteral: Token
  def longLiteral: Token
  def decimalLiteral: Token
  def expLiteral: Token
  def doubleLiteral: Token
  def floatLiteral: Token
  def commentToken: Token
  def docCommentToken: Token
  def singleQuoteString: Token
  def doubleQuoteString: Token
  def tripleQuoteString: Token
  def whiteSpace: Token
  def backQuotedIdentifier: Token
