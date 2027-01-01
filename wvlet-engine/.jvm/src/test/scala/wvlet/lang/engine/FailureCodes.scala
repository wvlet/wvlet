package wvlet.lang.engine

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

/** Checks that code fails with a status code */
trait FailureCodes:
  this: UniTest =>

  /** The error of `body`, which has to have this code */
  protected def failure(code: StatusCode)(body: => Any): WvletLangException =
    val e = intercept[WvletLangException](body)
    if e.statusCode != code then
      fail(s"Expected ${code}, but got ${e.statusCode}: ${e.getMessage}")
    e

  /** The message of the error of `body`, which has to have this code */
  protected def fails(code: StatusCode)(body: => Any): String = failure(code)(body).getMessage

end FailureCodes
