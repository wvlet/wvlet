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

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.catalog.ObjectDatabase
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.uni.cloud.CloudException
import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.cloud.storage.StorageException

/**
  * The object store where a cluster keeps `durable` exchanges (`design/distributed.md`, Durability
  * levels): attempt output under `<root>/<query>/<stage>/<task>/<attempt>/` in segment objects of
  * about `segmentBytes`, and the tasks' commit markers. Workers write and read it directly. Every
  * request goes through [[io]], which counts it; `prices` say what the requests cost and how far
  * apart two page ranges may be to be read in one GET. With `location`, processes on other hosts
  * open the same store with their own credentials ([[ExchangeStore.open]])
  */
final case class ExchangeStore(
    store: ObjectStore,
    root: ObjectUri,
    segmentBytes: Int = ObjectStoreSpool.DefaultSegmentBytes,
    prices: StorePrices = StorePrices.S3Standard,
    location: Option[ObjectDatabase] = None
):
  require(segmentBytes > 0, s"A segment needs a byte: ${segmentBytes}")

  def withSegmentBytes(n: Int): ExchangeStore   = copy(segmentBytes = n)
  def withPrices(p: StorePrices): ExchangeStore = copy(prices = p)

  def withLocation(l: ObjectDatabase): ExchangeStore = copy(location = Some(l))
  def noLocation(): ExchangeStore                    = copy(location = None)

  /**
    * What tells this location from every other one: the folder and the service that has it, as two
    * services may have buckets of one name. None if the service isn't known
    */
  def identity: Option[String] =
    for
      l <- location
      a = LogDatabases.resolved(l).access
      endpoint <-
        if root.scheme == "s3" then
          Some(a.s3.endpoint.getOrElse("AWS"))
        else
          a.endpoint
    yield s"${root} at ${endpoint}"

  /** `store`, counting requests */
  val io: CountingObjectStore = CountingObjectStore(store)

  /** The requests sent so far, and what they cost at `prices` */
  def requests: StoreRequests = io.requests
  def cost: Double            = prices.cost(requests)

  /** The commit markers of every query under the root */
  def markers: ObjectStoreCommitMarkers = ObjectStoreCommitMarkers(io, root)

  /** The spool attempt `attempt` of `task` writes */
  def spool(task: ProducerTask, attempt: Int): ObjectStoreSpool =
    new ObjectStoreSpool(
      io,
      ExchangePaths.under(root, ExchangePaths.attemptPath(task, attempt)),
      segmentBytes
    )

  /** A fetcher of the committed output of `attempt` of `task`, opened on its first fetch */
  def fetcher(task: ProducerTask, attempt: Int): PageFetcher =
    new PageFetcher:
      private lazy val output = CommittedOutput(
        ObjectStoreSpool.readIndex(io, root, task, attempt),
        ObjectStoreSpool(io, root, task, attempt),
        prices.mergeGapBytes
      )

      def fetch(bucket: Int, token: Long, maxBytes: Long): FetchResult = output.fetch(
        bucket,
        token,
        maxBytes
      )

  private def besideOutput(task: ProducerTask, attempt: Int, name: String): ObjectUri =
    ExchangePaths.under(root, s"${ExchangePaths.attemptPath(task, attempt)}/${name}")

  private def getIfExists(uri: ObjectUri): Option[Array[Byte]] =
    try
      Some(io.get(uri))
    catch
      case e: StorageException if e.isNotFound =>
        None

  /**
    * Keep the join keys that `attempt` of `task` reports, before it commits: a coordinator that
    * resumes the query filters the probe by them
    */
  def putKeys(task: ProducerTask, attempt: Int, keys: Array[Byte]): Unit = io.put(
    besideOutput(task, attempt, "keys"),
    keys
  )

  /** What [[putKeys]] kept, if anything */
  def keys(task: ProducerTask, attempt: Int): Option[Array[Byte]] = getIfExists(
    besideOutput(task, attempt, "keys")
  )

  /**
    * Keep the files that `attempt` of a write's `task` wrote to the target, before it commits: its
    * marker then stands for them
    */
  def putFiles(task: ProducerTask, attempt: Int, files: Array[Byte]): Unit = io.put(
    besideOutput(task, attempt, "files"),
    files
  )

  /** What [[putFiles]] kept, if anything */
  def files(task: ProducerTask, attempt: Int): Option[Array[Byte]] = getIfExists(
    besideOutput(task, attempt, "files")
  )

  /** What the servers of this store keep to take up their durable queries after a restart */
  def serverRecords: ServerRecords = ServerRecords(store, root)

  /** The journal of `query`, also what deletes its objects once it ends */
  def journal(query: String): QueryJournal = QueryJournal(io, root, query)

  /**
    * Write, read, list, and delete an object under the root, and check that the store refuses to
    * create one that exists, as commits rely on it. Throws what `who` lacks
    */
  def check(who: String): Unit =
    val probe = ExchangePaths.under(
      root,
      s"_probe/${java.lang.Long.toHexString(scala.util.Random.nextLong())}"
    )
    def step[A](what: String)(f: => A): A =
      try
        f
      catch
        case e: Exception if !e.isInstanceOf[InterruptedException] =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"${who} can't ${what} under the cluster's exchange location ${root}: ${ExchangeStore
                  .reason(
                    e
                  )}. Check the bucket, its region, and that the credentials of this host " +
                "may read, list, create, and delete objects there",
              e
            )
    val bytes   = Array[Byte](1, 2, 3)
    val created =
      try
        step("create objects")(store.put(probe, bytes))
        step("read objects")(store.get(probe))
        val c = step("create objects conditionally")(store.putIfAbsent(probe, bytes))
        step("list objects")(store.list(ExchangePaths.under(root, "_probe/"), recursive = true))
        step("delete objects")(store.delete(probe))
        c
      catch
        case e: Throwable =>
          // It may have been created before the step that failed
          scala.util.Try(store.delete(probe))
          throw e
    if created.isDefined then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"The object store of ${root} overwrites an object that a conditional write " +
            "(If-None-Match) should keep, so a cluster can't exchange data there"
        )

  end check

end ExchangeStore

object ExchangeStore:
  /** The store at `location`, reached with this process's credentials */
  def open(location: ObjectDatabase): ExchangeStore =
    val (store, root) = LogDatabases.operatorStore(location)
    ExchangeStore(store, root, location = Some(location))

  private def reason(e: Throwable): String =
    e match
      case c: CloudException =>
        s"${c.code} (${c.getMessage})"
      case _ =>
        Option(e.getMessage).getOrElse(e.toString)

end ExchangeStore
