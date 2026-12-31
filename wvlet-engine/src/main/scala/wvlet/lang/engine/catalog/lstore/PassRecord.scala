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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.lstore.LogStorage
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONLong
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.log.LogSupport

import java.nio.charset.StandardCharsets
import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * What the last expiry pass checked (`retention/checked.json`), which later passes don't check
  * again: every data file last modified before `cutoffMillis` was named by the log, an export, or
  * an open transaction, when the live branches were `branches` (by id) and the export folders
  * `exports`; `held` are the data files only an export still names; and the root partition sets
  * `sets` matched their checksums and had these sizes. The last pass that trusted no record was at
  * `fullMillis`
  */
private[lstore] case class PassRecord(
    cutoffMillis: Long,
    fullMillis: Long,
    branches: Set[String] = Set.empty,
    exports: Set[String] = Set.empty,
    sets: Map[String, Long] = Map.empty,
    held: Set[String] = Set.empty
):
  def withFullMillis(t: Long): PassRecord        = copy(fullMillis = t)
  def withSets(s: Map[String, Long]): PassRecord = copy(sets = s)

  def withHeld(h: Set[String]): PassRecord = copy(held = h)

  /** Adds the branches whose files the pass read, one of which may be gone before it ends */
  def withBranches(ids: Set[String]): PassRecord = copy(branches = branches ++ ids)

  def encode: Array[Byte] = JSONObject(
    Seq(
      "cutoff_millis" -> JSONLong(cutoffMillis),
      "full_millis"   -> JSONLong(fullMillis),
      "branches"      -> JSONArray(branches.toIndexedSeq.sorted.map(JSONString(_))),
      "exports"       -> JSONArray(exports.toIndexedSeq.sorted.map(JSONString(_))),
      "held"          -> JSONArray(held.toIndexedSeq.sorted.map(JSONString(_))),
      "sets"          -> JSONObject(sets.toSeq.sortBy(_._1).map((p, n) => p -> JSONLong(n)))
    )
  ).toJSON.getBytes(StandardCharsets.UTF_8)

end PassRecord

private[lstore] object PassRecord extends LogSupport:
  val path = s"${RetentionRecord.folder}checked.json"

  /** A pass this long after the last full one checks everything again */
  val FullCheckMillis: Long = 30L * 24 * 3600 * 1000

  /** The record a pass at `now` may rely on: None when a full check is due */
  def read(storage: LogStorage, now: Long): Option[PassRecord] =
    try
      storage
        .read(path)
        .map(decode)
        .filter(r => r.fullMillis <= now && now - r.fullMillis < FullCheckMillis)
    catch
      case NonFatal(e) =>
        warn(s"Checking the whole database: ${path} can't be read: ${e.getMessage}")
        None

  /** A plain put: a racing pass leaves the record of either, and each checked what it says */
  def write(storage: LogStorage, record: PassRecord): Unit =
    try
      storage.put(path, record.encode)
    catch
      case NonFatal(e) =>
        warn(s"${path} can't be written: ${e.getMessage}")

  private[lstore] def decode(bytes: Array[Byte]): PassRecord =
    JSON.parse(String(bytes, StandardCharsets.UTF_8)) match
      case JSONObject(fields) =>
        val m                                 = fields.toMap
        def strings(key: String): Set[String] =
          m.get(key) match
            case Some(JSONArray(xs)) =>
              xs.collect { case JSONString(s) =>
                  s
                }
                .toSet
            case _ =>
              throw IllegalArgumentException(s"no ${key}")
        def millis(key: String): Long =
          m.get(key) match
            case Some(JSONLong(t)) =>
              t
            case _ =>
              throw IllegalArgumentException(s"no ${key}")
        val sets =
          m.get("sets") match
            case Some(JSONObject(xs)) =>
              xs.collect { case (p, JSONLong(n)) =>
                  p -> n
                }
                .toMap
            case _ =>
              throw IllegalArgumentException("no sets")
        PassRecord(
          millis("cutoff_millis"),
          millis("full_millis"),
          strings("branches"),
          strings("exports"),
          sets,
          strings("held")
        )
      case _ =>
        throw IllegalArgumentException("not an object")

end PassRecord

/**
  * The root partition sets a pass needn't read before it deletes log batches: those it read itself
  * (`pass`), and those an earlier pass checked (`known`, with their sizes) that storage still lists
  * with the same size. A partition set never changes once written
  */
private[lstore] class SetChecks(
    storage: LogStorage,
    known: Map[String, Long],
    pass: PassPartitionSets
) extends LogSupport:
  private val passed = mutable.Map.empty[String, Long]

  // Listed once, when the pass has batches to delete
  private lazy val sizes: Map[String, Long] =
    storage.listInfo("partition_sets/").flatMap((p, i) => i.map(p -> _.size)).toMap

  def isIntact(path: String): Boolean =
    pass.hasRoot(path) || known.get(path).exists(n => sizes.get(path).contains(n))

  /**
    * Reads the sets of root `r` that aren't [[isIntact]] into the pass, whose later steps list
    * their files. A set that can't be read stays unchecked, for the root's own check to report
    */
  def load(r: CatalogRoot): Unit =
    if r.columnar then
      try
        pass.load(Nil, r.sets.map(_.set).filterNot(s => isIntact(s.path)))
      catch
        case NonFatal(e) =>
          warn(s"A partition set of root ${r.seq} can't be read: ${e.getMessage}")

  /** Root `r` was read with every partition set [[isIntact]] doesn't vouch for */
  def rootPassed(r: CatalogRoot): Unit = r
    .sets
    .map(_.set.path)
    .filterNot(passed.contains)
    .foreach(p => sizes.get(p).orElse(storage.info(p).map(_.size)).foreach(passed(p) = _))

  /** The sets to record: those of the roots this pass checked, and those of `known` still stored */
  def result: Map[String, Long] =
    if passed.isEmpty then
      known
    else
      known.filter((p, n) => sizes.get(p).contains(n)) ++ passed

end SetChecks
