package wvlet.lang.runner

import wvlet.uni.test.UniTest

/** Flows with routes and sensors, whose stages get the same rows on every engine */
trait FlowRouteSuite extends UniTest:
  /** Runs a flow, which must succeed, and returns a function to the sorted ids of a stage */
  protected def runForIds(wv: String): String => List[Long]

  test("route the rows of every case that names the same target to it") {
    val ids = runForIds("""flow SameTargetRouteFlow = {
        |  stage src = from [[1, 'us'], [2, 'ca'], [3, 'jp'], [4, 'mx'], [5, 'de']] as t(id, c)
        |  stage gate = from src | route {
        |    case _.c = 'us' -> na
        |    case _.c = 'jp' -> other
        |    case _.c = 'ca' -> na
        |    case _.c = 'mx' -> na
        |    else -> other
        |  }
        |  stage na = from gate | select id
        |  stage other = from gate | select id
        |}""".stripMargin)
    ids("na") shouldBe List(1L, 2L, 4L)
    ids("other") shouldBe List(3L, 5L)
  }

  test("route a row whose condition is null to the next matching case or else") {
    val ids = runForIds("""flow NullRouteFlow = {
        |  stage src = from [[1, 25, 'a'], [2, 15, 'b'], [3, null, 'c'], [4, null, 'd']] as t(id, age, c)
        |  stage gate = from src | route {
        |    case _.age >= 18 -> adult
        |    case _.c = 'd' -> special
        |    else -> minor
        |  }
        |  stage adult = from gate | select id
        |  stage special = from gate | select id
        |  stage minor = from gate | select id
        |}""".stripMargin)
    ids("adult") shouldBe List(1L)
    ids("special") shouldBe List(4L)
    ids("minor") shouldBe List(2L, 3L)
  }

  test("route each row once when percentages, conditions, and null keys mix") {
    val ids = runForIds("""flow MixedRouteFlow = {
        |  stage src = from [[1, 5], [2, 60], [3, 75], [4, null], [5, 7], [6, 95]] as t(id, k)
        |  stage gate = from src | route by k {
        |    case _.id = 5 -> pinned
        |    case 50 -> a
        |    case 20 -> b
        |    case 10 -> a
        |    case 20 -> b
        |  }
        |  stage pinned = from gate | select id
        |  stage a = from gate | select id
        |  stage b = from gate | select id
        |}""".stripMargin)
    ids("pinned") shouldBe List(5L)
    ids("a") shouldBe List(1L, 3L)
    ids("b") shouldBe List(2L, 4L, 6L)
  }

  test("route a row with a null key of hash as one with a null key") {
    val ids = runForIds("""flow HashNullRouteFlow = {
        |  stage src = from [[1, 5, 'x'], [2, null, 'x'], [3, 7, null], [4, null, null]] as t(id, k, v)
        |  stage gate_one = from src | route by hash(k) {
        |    case 50 -> one_a
        |    case 50 -> one_b
        |    else -> one_else
        |  }
        |  stage one_a = from gate_one | select id
        |  stage one_b = from gate_one | select id
        |  stage one_else = from gate_one | select id
        |  stage gate_two = from src | route by hash(k, v) {
        |    case 100 -> two_all
        |    else -> two_else
        |  }
        |  stage two_all = from gate_two | select id
        |  stage two_else = from gate_two | select id
        |  stage gate_last = from src | route by hash(k) {
        |    case 1 -> last_a
        |    case 99 -> last_b
        |  }
        |  stage last_a = from gate_last | select id
        |  stage last_b = from gate_last | select id
        |  stage gate_part = from src | route by hash(k) {
        |    case 99 -> part
        |  }
        |  stage part = from gate_part | select id
        |  stage gate_given = from src | route by hash(coalesce(k, 0)) {
        |    case 100 -> given
        |    else -> given_else
        |  }
        |  stage given = from gate_given | select id
        |  stage given_else = from gate_given | select id
        |  stage gate_guarded = from src | route by (if k is null then 0 else hash(k)) {
        |    case 100 -> guarded
        |    else -> guarded_else
        |  }
        |  stage guarded = from gate_guarded | select id
        |  stage guarded_else = from gate_guarded | select id
        |}""".stripMargin)
    ids("one_else") shouldBe List(2L, 4L)
    (ids("one_a") ++ ids("one_b")).sorted shouldBe List(1L, 3L)
    // One null key is enough
    ids("two_all") shouldBe List(1L)
    ids("two_else") shouldBe List(2L, 3L, 4L)
    // Without an else, to the last case of percentages that add up to 100, else nowhere
    ids("last_b").filter(Set(2L, 4L)) shouldBe List(2L, 4L)
    (ids("last_a") ++ ids("last_b")).sorted shouldBe List(1L, 2L, 3L, 4L)
    ids("part").filter(Set(2L, 4L)) shouldBe Nil
    // These keys are never null
    ids("given") shouldBe List(1L, 2L, 3L, 4L)
    ids("given_else") shouldBe Nil
    ids("guarded") shouldBe List(1L, 2L, 3L, 4L)
    ids("guarded_else") shouldBe Nil
  }

  test("call methods on the input columns in route cases") {
    val ids = runForIds("""flow RouteMethodFlow = {
        |  stage src = from [[1, 'ab'], [2, 'cd'], [3, 'ab']] as t(id, s)
        |  stage gate = from src | route {
        |    case _.s.upper = 'AB' -> hit
        |    else -> miss
        |  }
        |  stage hit = from gate | select id
        |  stage miss = from gate | select id
        |}""".stripMargin)
    ids("hit") shouldBe List(1L, 3L)
    ids("miss") shouldBe List(2L)
  }

  test("call methods on the input columns in a sensor condition") {
    val ids = runForIds("""flow SensorMethodFlow = {
        |  stage src = from [[1, 'ab'], [2, 'cd']] as t(id, s)
        |  stage gate with { poll_interval: 20ms, timeout: 20s } = from src | wait until _.s.upper = 'AB'
        |  stage bare with { poll_interval: 20ms, timeout: 20s } = from src | wait until s.upper.length = 2
        |}""".stripMargin)
    ids("gate") shouldBe List(1L, 2L)
    ids("bare") shouldBe List(1L, 2L)
  }

end FlowRouteSuite
