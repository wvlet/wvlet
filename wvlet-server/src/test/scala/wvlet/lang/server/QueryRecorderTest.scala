package wvlet.lang.server

import wvlet.lang.engine.exec.MemoryContext
import wvlet.uni.test.UniTest

class QueryRecorderTest extends UniTest:

  test("should say in its plan that a statement moved while it ran") {
    val r = QueryRecorder()
    r.engineQueryMoved("nowhere")
    r.enginePlans shouldBe Nil
    r.engineQueryStarted("Scan a", MemoryContext.NoOp)
    r.engineQueryPlaced("the cluster")
    r.engineQueryStarted("Scan b", MemoryContext.NoOp)
    r.engineQueryMoved("the local engine: why")
    r.engineQueryStarted("Scan c", MemoryContext.NoOp)
    r.enginePlans shouldBe
      Seq("Scan a", "Moved to the local engine: why\nRuns on the cluster\n\nScan b", "Scan c")
  }

  test("should not change another statement's plan once it keeps no more of them") {
    val r = QueryRecorder()
    (1 to QueryRecorder.MaxStatements + 1).foreach(i =>
      r.engineQueryStarted(s"Scan ${i}", MemoryContext.NoOp)
    )
    r.engineQueryMoved("the local engine")
    r.enginePlans.exists(_.contains("Moved")) shouldBe false
  }

end QueryRecorderTest
