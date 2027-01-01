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
package wvlet.lang.oltp.connector

import scala.collection.mutable

/**
  * What the clients of a replicated store did, over all servers, and the rows at the end. Each
  * transaction writes its id into the keys it changes, after it read them, so a key's value names
  * the last transaction that wrote it.
  */
object FailoverHistory:
  enum Outcome:
    /** Acknowledged at `version`, or for a transaction without writes, read at it */
    case Committed(version: Long)

    /** The store said that it isn't committed */
    case Refused

    /** The store said that it doesn't know, or the server died first */
    case Unknown

  /**
    * @param reads
    *   the keys read, and who wrote what was there, "" for nobody
    * @param from
    *   when it began, and `to`, when it ended, in milliseconds
    */
  case class Txn(
      id: String,
      reads: Map[Long, String],
      writes: Set[Long],
      from: Long,
      to: Long,
      outcome: Outcome
  )

  /**
    * The rules that the history breaks; none when it is serializable in the order of the versions,
    * holds each acknowledged transaction and no refused one, and no read missed a commit that was
    * acknowledged more than `clockMillis` before
    *
    * @param kept
    *   the ids of the transactions that the store holds at the end
    * @param last
    *   who wrote each key last
    */
  def problems(
      txns: Seq[Txn],
      kept: Set[String],
      last: Map[Long, String],
      clockMillis: Long
  ): Seq[String] =
    val found = mutable.ArrayBuffer.empty[String]
    val byId  = txns.map(t => t.id -> t).toMap
    kept
      .filterNot(byId.contains)
      .foreach(id => found += s"${id} is in the store, but nobody ran it")
    val writers = txns.filter(_.writes.nonEmpty)
    writers.foreach { t =>
      t.outcome match
        case Outcome.Committed(v) if !kept(t.id) =>
          found += s"${t.id} was acknowledged at ${v}, but is lost"
        case Outcome.Refused if kept(t.id) =>
          found += s"${t.id} was refused, but is in the store"
        case _ =>
    }
    val readers = txns.filter(t => t.writes.isEmpty && t.outcome.isInstanceOf[Outcome.Committed])
    val done    = writers.filter(t => kept(t.id)) ++ readers

    // Who wrote each key after whom
    val next = mutable.HashMap.empty[(Long, String), String]
    for
      t <- done
      k <- t.writes
    do
      next
        .put((k, t.reads(k)), t.id)
        .foreach(o => found += s"${o} and ${t.id} both replaced what ${t.reads(k)} wrote to ${k}")
    // A key that a kept transaction wrote may be missing, when only a part of it was applied
    (last.keySet ++ done.flatMap(_.writes)).foreach { k =>
      val w     = last.getOrElse(k, "")
      val chain = Iterator
        .iterate(Option(""))(_.flatMap(p => next.get((k, p))))
        .takeWhile(_.isDefined)
      val end = chain.take(txns.size + 1).foldLeft("")((_, p) => p.get)
      if end != w then
        found += (
          if last.contains(k) then
            s"Key ${k} was last written by ${w}, but its writes end with ${end}"
          else
            s"Key ${k} is missing, but ${end} wrote it"
        )
    }

    // Each edge says that a transaction comes before another
    val after = mutable.HashMap.empty[String, mutable.ArrayBuffer[String]]
    def edge(a: String, b: String): Unit =
      if a != b && a.nonEmpty then
        after.getOrElseUpdate(a, mutable.ArrayBuffer.empty) += b
    done.foreach { t =>
      t.reads
        .foreach { (k, w) =>
          if w.nonEmpty && !kept(w) then
            found += s"${t.id} read what ${w} wrote to ${k}, which isn't in the store"
          edge(w, t.id)
          next.get((k, w)).foreach(edge(t.id, _))
        }
    }
    val versions =
      done
        .collect { case t @ Txn(_, _, _, _, _, Outcome.Committed(v)) =>
          (v, t.writes.isEmpty, t.id)
        }
        .sorted
    val committed = versions.filterNot(_._2)
    committed
      .groupBy(_._1)
      .values
      .filter(_.size > 1)
      .foreach(ts => found += s"${ts.map(_._3).mkString(" and ")} have the same version")
    // Readers of one version are in no order
    var lastWriter = ""
    versions.foreach { (_, isReader, id) =>
      edge(lastWriter, id)
      if !isReader then
        lastWriter = id
    }
    val nextWriter = committed.map(c => (c._1, c._3))
    val writerAt   = java.util.TreeMap[Long, String]()
    nextWriter.foreach((v, id) => writerAt.put(v, id))
    versions
      .filter(_._2)
      .foreach((v, _, id) => Option(writerAt.higherEntry(v)).foreach(e => edge(id, e.getValue)))
    if hasCycle(done.map(_.id), after) then
      found += "No serial order agrees with the versions and with what the transactions read"

    // The version of the last commit that was acknowledged by a time
    val acknowledged = java.util.TreeMap[Long, Long]()
    writers
      .collect { case Txn(_, _, _, _, to, Outcome.Committed(v)) =>
        (to, v)
      }
      .sorted
      .foldLeft(0L) { case (max, (to, v)) =>
        acknowledged.put(to, max.max(v))
        max.max(v)
      }
    readers.foreach { t =>
      t.outcome match
        case Outcome.Committed(v) =>
          Option(acknowledged.lowerEntry(t.from - clockMillis))
            .filter(_.getValue > v)
            .foreach(e =>
              found += s"${t.id} read version ${v} after ${e.getValue} was acknowledged"
            )
        case _ =>
    }
    found.toSeq

  end problems

  private def hasCycle(ids: Seq[String], after: String => Option[Iterable[String]]): Boolean =
    val before = mutable.HashMap.empty[String, Int].withDefaultValue(0)
    ids.foreach(a => after(a).foreach(_.foreach(b => before(b) += 1)))
    val free = mutable.Queue.from(ids.filter(before(_) == 0))
    var seen = 0
    while free.nonEmpty do
      seen += 1
      after(free.dequeue()).foreach(
        _.foreach { b =>
          before(b) -= 1
          if before(b) == 0 then
            free += b
        }
      )
    seen < ids.size

  private def hasCycle(
      ids: Seq[String],
      after: mutable.HashMap[String, mutable.ArrayBuffer[String]]
  ): Boolean = hasCycle(ids, after.get(_))

end FailoverHistory
