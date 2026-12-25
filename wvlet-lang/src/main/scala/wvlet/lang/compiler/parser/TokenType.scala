package wvlet.lang.compiler.parser

trait TokenTypeInfo[Token]:
  def empty: Token
  def errorToken: Token
  def eofToken: Token
  def identifier: Token
  def keywordsAndSymbols: KeywordTable[Token]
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
