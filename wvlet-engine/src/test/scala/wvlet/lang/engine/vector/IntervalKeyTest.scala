package wvlet.lang.engine.vector

import wvlet.uni.test.UniTest

class IntervalKeyTest extends UniTest:
  test("should print the key of an interval as an interval, for messages on duplicate keys") {
    Interval.key(Interval(0, 1, 0L)).toString shouldBe "1 day"
    Interval.key(Interval(0, 0, Interval.MicrosPerDay)).toString shouldBe "1 day"
  }

end IntervalKeyTest
