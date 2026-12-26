package wvlet.lang.compiler.parser

import scala.annotation.switch

object Tokens:
  // Line Feed '\n'
  inline val LF = '\u000A'
  // Form Feed '\f'
  inline val FF = '\u000C'
  // Carriage Return '\r'
  inline val CR = '\u000D'
  // Substitute (SUB), which is used as the EOF marker in Windows
  inline val SU = '\u001A'

  def isLineBreakChar(c: Char): Boolean =
    (c: @switch) match
      case LF | FF | CR | SU =>
        true
      case _ =>
        false

  /**
    * White space character but not a new line (\n)
    *
    * @param c
    * @return
    */
  def isWhiteSpaceChar(c: Char): Boolean =
    (c: @switch) match
      case ' ' | '\t' | CR =>
        true
      case _ =>
        false

  def isNumberSeparator(ch: Char): Boolean = ch == '_'

  /** The digits of a number without the separators */
  def removeUnderscore(number: String): String =
    if number.indexOf('_') < 0 then
      number
    else
      number.replace("_", "")

end Tokens
