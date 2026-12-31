/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.oltp

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONBoolean
import wvlet.uni.json.JSON.JSONLong
import wvlet.uni.json.JSON.JSONNull
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.test.UniTest

import java.util.concurrent.atomic.AtomicInteger
import scala.io.Source
import scala.util.Using

/**
  * Replays the `commits` traces of the Lean model (`formal/WvletFormal/Oltp/Commit.lean`, exported
  * by `lake exe oltp-traces`) against the store with 1, 2, and 3 key-range resolvers: each
  * transaction must be accepted or rejected as the model decides, with the model's version, and a
  * read of the whole store, and of a replica following it, at every version must return the model's
  * state.
  */
class OltpCommitConformanceTest extends UniTest:
  import OltpConformance.*

  private val cases = arr(fixture("commits"))

  test("should have traces") {
    (cases.size > 100) shouldBe true
  }

  for r <- 1 to 3 do
    test(s"should decide every traced commit as the model does with ${r} resolvers") {
      cases.foreach { c =>
        replay(obj(c), r)
      }
    }

  // Commit.lean's checks, with Pipeline.lean's schedule of syncs and answers
  test("should check, append, and answer commits that arrive during syncs as the model does") {
    val pipelines = arr(fixture("pipelines"))
    (pipelines.size > 30) shouldBe true
    pipelines.foreach(c => replayPipeline(obj(c)))
  }

  private def replayPipeline(c: Map[String, JSONValue]): Unit =
    val log   = HeldLog()
    val store = OltpStore(OltpConfig(), log, LsmStore.inMemory(), Some(Resolver(splits(2), None)))
    // Traces check commits during every append
    store.appendsAlone = false
    val answered = AtomicInteger(0)
    var sent     = 0
    try
      arr(c("steps"))
        .map(obj)
        .zipWithIndex
        .foreach { (step, i) =>
          val before = log.written
          step.get("submit").map(obj) match
            case Some(t) =>
              val (iso, rv, reads, writes) = txnOf(t)
              val req                      = request(iso, rv, reads, writes)
              sent += 1
              val run: Runnable =
                () =>
                  try
                    store.commit(req)
                    answered.incrementAndGet()
                  catch
                    case e: WvletLangException if e.statusCode == StatusCode.COMMIT_CONFLICT =>
                      answered.incrementAndGet()
              val client = Thread(run)
              client.setDaemon(true)
              client.start()
            case None =>
              if before > store.currentVersion then
                log.finishAppend()
          def got = Seq(
            store.checkedVersion,
            log.written,
            store.currentVersion,
            store.checkedVersion + store.stats.aborts - sent,
            answered.get().toLong
          )
          val want =
            Seq("checked", "written", "applied").map(k => num(step(k))) :+ 0L :+
              num(step("answered"))
          HeldLog.eventually(s"${str(c("name"))}, step ${i}: got ${got}, want ${want}")(got == want)
        }
    finally // Appends that a failed check left waiting
      (0 until sent).foreach(_ => log.finishAppend())
      store.close()
    end try

  end replayPipeline

  private def replay(c: Map[String, JSONValue], resolvers: Int): Unit =
    val name   = str(c("name"))
    val window = c
      .get("window")
      .collect { case JSONLong(w) =>
        w
      }
    val store   = OltpStore.inMemory(check = Some(Resolver(splits(resolvers), window)))
    val replica = store.newReplica()
    try
      val txns     = arr(c("txns")).map(obj)
      val expected = arr(c("results")).map(obj)
      txns
        .zip(expected)
        .zipWithIndex
        .foreach { case ((t, e), i) =>
          val (iso, rv, reads, writes) = txnOf(t)
          val got                      = submit(store, iso, rv, reads, writes)
          val want                     =
            if e("accepted") == JSONBoolean(true) then
              Some(num(e("version")))
            else
              None
          if got != want then
            fail(s"${name} (${resolvers} resolvers), transaction ${i}: got ${got}, want ${want}")
        }
      val states = arr(c("states"))
      store.currentVersion shouldBe (states.size - 1).toLong
      replica.waitFor(store.currentVersion) shouldBe true
      states
        .zipWithIndex
        .foreach { case (s, v) =>
          val want = arr(s).map(kv => arr(kv).map(num))
          for (where, source) <- Seq("store" -> store, "replica" -> replica) do
            val got =
              source
                .scan(KeyRange(Bytes.empty, None), v)
                .map((k, x) => List(Bytes.readLong(k, 0), Bytes.readLong(x, 0)))
                .toList
            if got != want then
              fail(
                s"${name} (${resolvers} resolvers), ${where} state at ${v}: got ${got}, want ${want}"
              )
        }
    finally
      replica.close()
      store.close()
    end try

  end replay

  private def txnOf(t: Map[String, JSONValue]): (Isolation, Long, List[(Long, Long)], List[Write]) =
    val iso   = Isolation.valueOf(str(t("iso")).toUpperCase)
    val rv    = num(t("readVersion"))
    val reads = arr(t("reads")).map { r =>
      val List(lo, hi) = arr(r).map(num)
      (lo, hi)
    }
    val writes = arr(t("writes")).map { w =>
      arr(w) match
        case List(k, _: JSONNull) =>
          Write(key(num(k)), None)
        case List(k, v) =>
          Write(key(num(k)), Some(key(num(v))))
        case other =>
          fail(s"Bad write ${other}")
    }
    (iso, rv, reads, writes)

  private def request(
      iso: Isolation,
      rv: Long,
      reads: List[(Long, Long)],
      writes: List[Write]
  ): CommitRequest =
    val lastWins = writes.reverse.distinctBy(_.key).reverse.toIndexedSeq
    CommitRequest(
      iso,
      rv,
      IndexedSeq.empty,
      reads.map((lo, hi) => KeyRange(key(lo), Some(key(hi)))).toIndexedSeq,
      lastWins
    )

  /**
    * Runs one traced transaction through the transaction API when its read version is committed,
    * and as a raw request otherwise (a read version in the future can't open a snapshot). Returns
    * the commit version, or None when it was rejected.
    */
  private def submit(
      store: OltpStore,
      iso: Isolation,
      rv: Long,
      reads: List[(Long, Long)],
      writes: List[Write]
  ): Option[Long] =
    try
      if rv <= store.currentVersion then
        val t = store.beginAt(rv, iso)
        reads.foreach { (lo, hi) =>
          if hi == lo + 1 then
            t.get(key(lo))
          else
            t.scan(key(lo), Some(key(hi)))
        }
        writes.foreach { w =>
          w.value match
            case Some(v) =>
              t.put(w.key, v)
            case None =>
              t.delete(w.key)
        }
        Some(t.commit())
      else
        Some(store.commit(request(iso, rv, reads, writes)))
    catch
      case e: WvletLangException if e.statusCode == StatusCode.COMMIT_CONFLICT =>
        None

end OltpCommitConformanceTest

/** Reading the Lean model's trace fixture */
object OltpConformance:
  lazy val fixture: Map[String, JSONValue] =
    val text =
      Using.resource(
        Source.fromInputStream(getClass.getResourceAsStream("/wvlet/lang/oltp/oltp-traces.json"))
      )(_.mkString)
    obj(JSON.parse(text))

  /** Trace keys and values are natural numbers, encoded so byte order matches number order */
  def key(n: Long): Bytes = Bytes.ofLong(n)

  /** Resolver splits that cut the traces' key ranges */
  def splits(resolvers: Int): IndexedSeq[Bytes] =
    resolvers match
      case 1 =>
        IndexedSeq.empty
      case 2 =>
        IndexedSeq(key(2))
      case 3 =>
        IndexedSeq(key(1), key(4))
      case n =>
        (1 until n).map(i => key(i.toLong))

  def obj(v: JSONValue): Map[String, JSONValue] =
    v match
      case JSONObject(entries) =>
        entries.toMap
      case other =>
        throw AssertionError(s"Expected a JSON object: ${other.toJSON}")

  def arr(v: JSONValue): List[JSONValue] =
    v match
      case JSONArray(elems) =>
        elems.toList
      case other =>
        throw AssertionError(s"Expected a JSON array: ${other.toJSON}")

  def num(v: JSONValue): Long =
    v match
      case JSONLong(n) =>
        n
      case other =>
        throw AssertionError(s"Expected an integer: ${other.toJSON}")

  def str(v: JSONValue): String =
    v match
      case JSONString(s) =>
        s
      case other =>
        throw AssertionError(s"Expected a string: ${other.toJSON}")

  /** The writes of a traced transaction: `[key, value]` pairs, whose value is null for a delete */
  def writesOf(v: JSONValue): List[(Long, Option[Long])] = arr(v)
    .map(arr)
    .map {
      case List(k, _: JSONNull) =>
        num(k) -> None
      case List(k, v) =>
        num(k) -> Some(num(v))
      case other =>
        throw AssertionError(s"Unexpected write: ${other}")
    }

end OltpConformance
