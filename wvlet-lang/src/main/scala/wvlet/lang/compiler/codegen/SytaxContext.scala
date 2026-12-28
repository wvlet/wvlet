package wvlet.lang.compiler.codegen

sealed trait SyntaxContext:
  import SyntaxContext.*
  def inFromClause: Boolean = this == InFromClause || this == InNamedFromClause
  def isNested: Boolean     = this == InSubQuery

object SyntaxContext:
  case object InStatement  extends SyntaxContext
  case object InSubQuery   extends SyntaxContext
  case object InFromClause extends SyntaxContext

  /** A FROM input that gets an alias after it */
  case object InNamedFromClause extends SyntaxContext
