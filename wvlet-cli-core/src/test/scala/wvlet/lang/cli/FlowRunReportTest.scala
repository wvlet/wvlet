package wvlet.lang.cli

import wvlet.uni.test.UniTest

class FlowRunReportTest extends UniTest:
  test("should print times as java.time.Instant does") {
    FlowRunReport.timeText(0L) shouldBe "1970-01-01T00:00:00Z"
    FlowRunReport.timeText(1767323045678L) shouldBe "2026-01-02T03:04:05.678Z"
    FlowRunReport.timeText(1767323045050L) shouldBe "2026-01-02T03:04:05.050Z"
    FlowRunReport.timeText(-1L) shouldBe "1969-12-31T23:59:59.999Z"
  }
