package wvlet.lang.compiler.parser

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.model.plan.LogicalPlan

/**
  * What could be read of a text
  *
  * @param plan
  *   the statements without a syntax error
  * @param errors
  *   in the order of the text
  */
case class ParsedText(plan: LogicalPlan, errors: List[Throwable]):

  /** The errors as those of a query, also an unexpected failure of the parser */
  def syntaxErrors: List[WvletLangException] = errors.map {
    case e: WvletLangException =>
      e
    case e =>
      StatusCode.SYNTAX_ERROR.newException(Option(e.getMessage).getOrElse(e.toString), e)
  }

  /** The plan, if the whole text could be read. Otherwise, fails with every error in the message */
  def planOrThrow: LogicalPlan =
    errors match
      case Nil =>
        plan
      case (first: WvletLangException) :: (others @ _ :: _) =>
        val messages = (first :: others).map(_.getMessage.stripTrailing)
        throw first.copy(message = messages.mkString("\n\n"), cause = first)
      case first :: _ =>
        throw first

end ParsedText

object ParsedText:
  /** The number of errors after which strict parsing gives up */
  val maxErrorsInMessage: Int = 5
