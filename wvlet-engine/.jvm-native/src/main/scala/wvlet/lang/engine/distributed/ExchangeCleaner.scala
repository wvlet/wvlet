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
package wvlet.lang.engine.distributed

import wvlet.lang.lstore.ObjectLogStorage
import wvlet.uni.cloud.storage.ObjectInfo
import wvlet.uni.log.LogSupport

import java.util.concurrent.atomic.AtomicInteger
import scala.collection.mutable

/**
  * When an [[ExchangeCleaner]] works: a running query says it is alive every `aliveMillis`, an
  * ended query's folder is deleted again after `lateMillis` for what its workers wrote late, and
  * every `sweepMillis` the folders of queries without a new object for `idleMillis` are deleted, or
  * for `keptMillis` if a server that restarts can go on with the query ([[ServerRecords]]). Every
  * `checkMillis` the coordinator looks whether another one took over a query it runs
  */
final case class CleanerOptions(
    aliveMillis: Long = 10L * 60 * 1000,
    lateMillis: Long = 10L * 60 * 1000,
    sweepMillis: Long = 15L * 60 * 1000,
    idleMillis: Long = 60L * 60 * 1000,
    keptMillis: Long = 3L * 24 * 60 * 60 * 1000,
    checkMillis: Long = 30L * 1000,
    deleteThreads: Int = 8
):
  def withAliveMillis(ms: Long): CleanerOptions = copy(aliveMillis = ms)
  def withLateMillis(ms: Long): CleanerOptions  = copy(lateMillis = ms)
  def withSweepMillis(ms: Long): CleanerOptions = copy(sweepMillis = ms)
  def withIdleMillis(ms: Long): CleanerOptions  = copy(idleMillis = ms)
  def withKeptMillis(ms: Long): CleanerOptions  = copy(keptMillis = ms)
  def withCheckMillis(ms: Long): CleanerOptions = copy(checkMillis = ms)
  def withDeleteThreads(n: Int): CleanerOptions = copy(deleteThreads = n)

/**
  * Deletes the exchange objects of durable queries from `store`, on threads of its own: of each
  * query that ended, and of queries that a coordinator left behind when it died
  * (`design/distributed.md`, Durability levels). `running` gives the durable queries that run here
  * now. Coordinators may share a location: each keeps the others' running queries, as they say they
  * are alive. Only folders with the name of a query are touched, and the records of queries that
  * are gone ([[ServerRecords]]). `check` runs every [[CleanerOptions.checkMillis]]
  */
class ExchangeCleaner(
    store: ExchangeStore,
    running: () => Set[String],
    options: CleanerOptions = CleanerOptions(),
    check: () => Unit = () => ()
) extends AutoCloseable
    with LogSupport:
  private val lock = Object()
  // `last`: its epochs go too
  private case class Due(query: String, at: Long, last: Boolean)

  // Queries to delete. Guarded by `lock`
  private val due = mutable.ArrayBuffer.empty[Due]
  @volatile
  private var closed = false

  private var lastCheck = 0L
  // Not at once: a server that starts first takes up the queries of its last run
  private var lastSweep =
    System.currentTimeMillis() - options.sweepMillis + options.lateMillis.min(options.sweepMillis)

  private val thread = Thread(() => loop(), "wvlet-exchange-cleaner")
  // Apart from the deletes: other servers delete a query that gives no sign of life while they last
  private val aliveThread = Thread(() => renew(), "wvlet-exchange-alive")
  private val threads     = Seq(thread, aliveThread)
  threads.foreach(_.setDaemon(true))

  def start(): Unit = threads.foreach(_.start())

  /** Delete the objects of `query`, which this coordinator no longer runs */
  def queryEnded(query: String): Unit = lock.synchronized {
    val now = System.currentTimeMillis()
    due += Due(query, now, last = false)
    due += Due(query, now + options.lateMillis, last = true)
    lock.notifyAll()
  }

  /** Stop; what is left is deleted by a later cleaner of the location */
  def close(): Unit =
    closed = true
    lock.synchronized(lock.notifyAll())
    threads.foreach(_.interrupt())

  private def renew(): Unit =
    try
      while !closed do
        val renewed = running()
          .toSeq
          .map(q => attempt(s"renew query ${q}")(store.journal(q).markAlive()))
        Thread.sleep(
          if renewed.forall(identity) then
            options.aliveMillis
          else
            options.checkMillis.min(options.aliveMillis)
        )
    catch
      case _: InterruptedException =>
        ()

  private def loop(): Unit =
    try
      while !closed do
        val now   = System.currentTimeMillis()
        val ended = lock.synchronized {
          val (ready, later) = due.partition(_.at <= now)
          due.clear()
          due ++= later
          // Both when this comes late
          ready.toSeq.groupBy(_.query).map((q, ds) => q -> ds.exists(_.last))
        }
        ended.foreach { (q, last) =>
          attempt(s"delete the exchange objects of query ${q}") {
            val j = store.journal(q)
            delete(j.purgeable())
            if last then
              j.deleteEpochs()
          }
        }
        if now - lastCheck >= options.checkMillis then
          lastCheck = now
          attempt("look whether another server took over a query")(check())
        if now - lastSweep >= options.sweepMillis then
          lastSweep = now
          attempt(s"look for leftovers under ${store.root}")(sweep(now))
        lock.synchronized {
          val next = (
            due.iterator.map(_.at) ++
              Iterator(lastSweep + options.sweepMillis, lastCheck + options.checkMillis)
          ).min
          val wait = next - System.currentTimeMillis()
          if !closed && wait > 0 then
            lock.wait(wait)
        }
    catch
      case _: InterruptedException =>
        ()

  // Whether it worked. A store that fails now is asked again later
  private def attempt(what: String)(f: => Unit): Boolean =
    !closed && {
      try
        f
        true
      catch
        case e: Exception if !e.isInstanceOf[InterruptedException] && !closed =>
          warn(s"Failed to ${what}: ${e}")
          false
        case _: Exception if closed =>
          false
    }

  /**
    * Delete the folders of queries that ended a while ago, which a server that stopped had no time
    * for, and of those that nothing has written to since `now` minus the time they are kept.
    * Returns the queries deleted
    */
  def sweep(now: Long): Seq[String] =
    // An object whose time can't be read keeps its query
    def isBefore(o: ObjectInfo, millis: Long): Boolean = o
      .lastModified
      .flatMap(ObjectLogStorage.parseTime)
      .exists(_ < millis)
    val records                                              = store.serverRecords.all()
    val recorded                                             = records.map(_._1.query).toSet
    def isIdle(q: String, objects: Seq[ObjectInfo]): Boolean =
      val millis =
        if recorded.contains(q) then
          options.keptMillis
        else
          options.idleMillis
      objects.forall(isBefore(_, now - millis))
    def hasEnded(j: QueryJournal, objects: Seq[ObjectInfo]): Boolean =
      val epochs = objects.filter(_.uri.key.contains("/_epochs/"))
      epochs.nonEmpty && epochs.forall(isBefore(_, now - options.lateMillis)) && j.isEnded
    val folders = store
      .io
      .list(ExchangePaths.under(store.root, ""), recursive = false)
      .filter(_.isDirectory)
      .map(_.uri.key.stripSuffix("/").split('/').last)
      .filter(ExchangeCleaner.isQuery)
    val live      = running()
    val abandoned = folders.filter { q =>
      !live.contains(q) && {
        val journal = store.journal(q)
        val objects = journal.objects()
        objects.nonEmpty && (isIdle(q, objects) || hasEnded(journal, objects))
      }
    }
    abandoned.foreach { q =>
      info(s"Deleting the exchange objects of query ${q}, which a stopped server left behind")
      val journal = store.journal(q)
      delete(journal.purgeable())
      journal.deleteEpochs()
    }
    records
      .filter((r, o) => isBefore(o, now - options.keptMillis) && !live.contains(r.query))
      .filter((r, _) => store.journal(r.query).objects().isEmpty)
      .foreach((r, _) => store.serverRecords.delete(r))
    abandoned

  end sweep

  private def delete(objects: Seq[ObjectInfo]): Unit =
    val next    = AtomicInteger()
    val failure = java.util.concurrent.atomic.AtomicReference[Exception](null)
    val threads =
      IndexedSeq.tabulate(options.deleteThreads.min(objects.size)) { i =>
        val t = Thread(
          () =>
            try
              var k = next.getAndIncrement()
              while k < objects.size && !closed && failure.get() == null do
                store.io.delete(objects(k).uri)
                k = next.getAndIncrement()
            catch
              case e: Exception =>
                failure.compareAndSet(null, e)
                ()
          ,
          s"wvlet-exchange-delete-${i}"
        )
        t.setDaemon(true)
        t.start()
        t
      }
    threads.foreach(_.join())
    Option(failure.get()).foreach(e => throw e)

  end delete

end ExchangeCleaner

object ExchangeCleaner:
  // The ids a coordinator with an exchange store gives its queries
  private val QueryId = "q[0-9a-f]{1,12}-[0-9]+".r

  /** Whether `name` is the folder of a query */
  def isQuery(name: String): Boolean = QueryId.matches(name)
