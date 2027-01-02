package wvlet.lang.runner

import wvlet.uni.test.UniTest

class WaitDurationTest extends UniTest:

  test("should read the text of a wait, however long it is") {
    FlowLowering.parseDurationString("30 minutes") shouldBe 1800000L
    FlowLowering.parseDurationString("2d") shouldBe 172800000L
    (FlowLowering.parseDurationString("200000000000 days") > 0) shouldBe true
    (FlowLowering.parseDurationString("99999999999999999999 ms") > 0) shouldBe true
  }

end WaitDurationTest
