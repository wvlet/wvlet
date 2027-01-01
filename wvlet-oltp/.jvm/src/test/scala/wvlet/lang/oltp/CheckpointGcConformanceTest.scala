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

import wvlet.lang.lstore.MemoryObjectStore
import wvlet.lang.test.LeanFixture.*
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.json.JSON.JSONBoolean
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.test.UniTest

/**
  * Replays the `checkpoints` traces of the Lean model (`formal/WvletFormal/Oltp/Checkpoints.lean`)
  * against [[CheckpointStore]], [[CheckpointLeases]], and the floor of [[CheckpointCollector]]:
  * after every publish, lease, attach, release, expiry, and collection the published checkpoints
  * and runs must equal the model's, and every checkpoint a replica reads must still have all of its
  * runs.
  *
  * Run n is published as `r<n>.run`. An attach applies when the checkpoint is published and the
  * replica's lease is at or below it, as `ReplicaClient` checks after it leases a checkpoint. A
  * replica reads every checkpoint it attached to until it releases it, as [[ClientReplica]] keeps
  * the checkpoint of a read in flight across a switch.
  */
class CheckpointGcConformanceTest extends UniTest:
  import OltpConformance.*

  private val cases = arr(fixture("checkpoints"))

  test("should have traces") {
    (cases.size > 15) shouldBe true
  }

  test("should keep and delete checkpoints and runs as the model does") {
    cases.foreach(c => replay(obj(c)))
  }

  private def runName(n: Long): String = s"r${n}.run"

  private def replay(c: Map[String, JSONValue]): Unit =
    val name        = str(c("name"))
    val checkpoints = CheckpointStore(
      MemoryObjectStore(),
      ObjectUri("test", name.hashCode.toString)
    )
    val leases   = scala.collection.mutable.Map.empty[String, Long]
    val reading  = scala.collection.mutable.Map.empty[String, Set[Long]]
    val steps    = arr(c("steps")).map(obj)
    val expected = arr(c("results")).map(obj)
    steps
      .zip(expected)
      .zipWithIndex
      .foreach { case ((s, e), i) =>
        val at                  = s"${name}, step ${i}"
        val applied             = e("applied") == JSONBoolean(true)
        def pair(field: String) =
          val List(a, b) = arr(s(field)).map(long)
          (a, b)
        def check(ok: Boolean): Unit = s"${at}: ${ok}" shouldBe s"${at}: ${applied}"
        if s.contains("publish") then
          val List(v, rs) = arr(s("publish"))
          val version     = long(v)
          check(checkpoints.versions.forall(_ < version))
          if applied then
            val refs = arr(rs)
              .map(long)
              .map { r =>
                checkpoints.publishRun(
                  Iterator(Versioned(Bytes("k"), version, Some(Bytes("v")))),
                  version,
                  name = Some(runName(r))
                )
              }
            checkpoints.publish(Checkpoint(version, version, refs.toIndexedSeq))
        else if s.contains("lease") then
          val (r, v) = pair("lease")
          check(reading.getOrElse(r.toString, Set.empty).forall(v <= _))
          if applied then
            leases(r.toString) = v
        else if s.contains("attach") then
          val (r, v) = pair("attach")
          check(checkpoints.readOption(v).isDefined && leases.get(r.toString).exists(_ <= v))
          if applied then
            reading(r.toString) = reading.getOrElse(r.toString, Set.empty) + v
        else if s.contains("release") then
          val (r, v) = pair("release")
          reading(r.toString) = reading.getOrElse(r.toString, Set.empty) - v
        else if s.contains("expire") then
          val r = long(s("expire")).toString
          leases.remove(r)
          reading.remove(r)
        else
          val (keep, bound) = pair("collect")
          val floor         = CheckpointCollector.floor(
            CheckpointCollector.newestKept(checkpoints.versions, keep.toInt),
            bound
          )
          // The model lets a replica lease below an earlier floor, which `renew` refuses, so each
          // collection gets a table of its own
          val current = CheckpointLeases(Long.MaxValue)
          leases.foreach((r, v) => current.renew(r, v))
          checkpoints.collect(current.fixFloor(floor))
        end if
        s"${at}: ${checkpoints.versions}" shouldBe
          s"${at}: ${arr(e("checkpoints")).map(long).toIndexedSeq}"
        s"${at}: ${checkpoints.runNames.sorted}" shouldBe
          s"${at}: ${arr(e("runs")).map(long).map(runName).sorted}"
        for
          (r, vs) <- reading;
          v       <- vs
        do
          val runs  = checkpoints.readOption(v).map(_.runs.map(_.name)).getOrElse(Nil)
          val names = checkpoints.runNames.toSet
          s"${at}: replica ${r} reads ${v}: ${checkpoints.readOption(v).isDefined} ${runs.forall(
              names.contains
            )}" shouldBe s"${at}: replica ${r} reads ${v}: true true"
      }

  end replay

end CheckpointGcConformanceTest
