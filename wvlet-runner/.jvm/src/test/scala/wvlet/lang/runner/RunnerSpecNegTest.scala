package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.uni.test.UniTest

/** The checks of [[RunnerSpecNeg]] can fail */
class RunnerSpecNegTest extends UniTest:
  import RunnerSpecNeg.mismatch

  private val source = "-- error: SYNTAX_ERROR already exists\nselect 1"
  private val error  = StatusCode.SYNTAX_ERROR.newException("Table t already exists")

  test("accept only the stated error") {
    mismatch(source, Some(error)) shouldBe None
    mismatch(source, Some(StatusCode.TYPE_ERROR.newException("already exists"))).isDefined shouldBe
      true
    mismatch(source, Some(StatusCode.SYNTAX_ERROR.newException("other"))).isDefined shouldBe true
    mismatch(source, Some(IllegalStateException("already exists"))).isDefined shouldBe true
  }

  test("reject a file that runs, or states no error") {
    mismatch(source, None).isDefined shouldBe true
    mismatch("select 1", Some(error)).isDefined shouldBe true
    mismatch(s"${source}\n${source}", Some(error)).isDefined shouldBe true
  }

end RunnerSpecNegTest
