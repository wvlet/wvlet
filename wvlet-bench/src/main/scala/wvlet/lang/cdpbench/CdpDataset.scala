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
package wvlet.lang.cdpbench

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.catalog.DataFileWriter
import wvlet.lang.engine.vector.*
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString

import java.io.IOException
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.security.MessageDigest
import java.time.LocalDateTime
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import scala.concurrent.Await
import scala.concurrent.ExecutionContext
import scala.concurrent.Future
import scala.concurrent.duration.Duration

/** What a generated dataset holds, as written to its `manifest.json` */
case class CdpManifest(
    params: CdpGenParams,
    rows: Seq[(String, Long)],
    checksum: String,
    observed: Seq[(String, Double)]
):
  def fixtureId: String = params.fixtureId

/**
  * Writes and reads generated cdp-bench datasets: one folder per fixture with a folder of Parquet
  * files per table (one file per block of people) and `manifest.json`
  */
object CdpDataset:
  /** The tables of a dataset, as folder names under the dataset folder */
  val tables: Seq[String] = Seq(
    "customers",
    "attribute_updates",
    "deletion_requests",
    "snapshot_events",
    "stream_events",
    "order_lines",
    "order_updates",
    "truth/identities"
  )

  /** The tables that don't depend on the people, written once per dataset */
  val referenceTables: Seq[String] = Seq("products", "campaigns")

  /** Every table of a dataset */
  def allTables: Seq[String] = tables ++ referenceTables

  val manifestFile: String = "manifest.json"

  private val timeFormat = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")

  /** A UTC epoch second as `yyyy-MM-dd HH:mm:ss` */
  def timeText(sec: Long): String = LocalDateTime
    .ofEpochSecond(sec, 0, ZoneOffset.UTC)
    .format(timeFormat)

  private def schema(fields: (String, PType)*): Schema = Schema(
    fields.map((n, t) => Field(n, t)).toIndexedSeq
  )

  private val eventSchema = schema(
    "event_id"     -> PType.Str,
    "anonymous_id" -> PType.Str,
    "customer_id"  -> PType.Str,
    "session_id"   -> PType.Str,
    "source"       -> PType.Str,
    "event_type"   -> PType.Str,
    "product_id"   -> PType.Str,
    "amount"       -> PType.Float64,
    "currency"     -> PType.Str,
    "event_time"   -> PType.Str,
    "received_at"  -> PType.Str,
    "campaign_id"  -> PType.Str
  )

  private val orderLineSchema = schema(
    "order_id"    -> PType.Str,
    "line_no"     -> PType.Int64,
    "product_id"  -> PType.Str,
    "quantity"    -> PType.Int64,
    "unit_price"  -> PType.Float64,
    "received_at" -> PType.Str
  )

  private val orderUpdateSchema = schema(
    "order_id"    -> PType.Str,
    "line_no"     -> PType.Int64,
    "status"      -> PType.Str,
    "updated_at"  -> PType.Str,
    "received_at" -> PType.Str
  )

  private val productSchema = schema(
    "product_id"  -> PType.Str,
    "category"    -> PType.Str,
    "brand"       -> PType.Str,
    "price_tier"  -> PType.Str,
    "list_price"  -> PType.Int64,
    "currency"    -> PType.Str,
    "updated_at"  -> PType.Str,
    "received_at" -> PType.Str
  )

  private val campaignSchema = schema(
    "campaign_id" -> PType.Str,
    "channel"     -> PType.Str,
    "objective"   -> PType.Str,
    "category"    -> PType.Str,
    "updated_at"  -> PType.Str,
    "received_at" -> PType.Str
  )

  private val customerSchema = schema(
    "customer_id"     -> PType.Str,
    "email"           -> PType.Str,
    "phone"           -> PType.Str,
    "country"         -> PType.Str,
    "time_zone"       -> PType.Str,
    "signup_channel"  -> PType.Str,
    "lifecycle_stage" -> PType.Str,
    "email_opt_in"    -> PType.Bool,
    "push_opt_in"     -> PType.Bool,
    "created_at"      -> PType.Str
  )

  private val attributeUpdateSchema = schema(
    "customer_id"     -> PType.Str,
    "lifecycle_stage" -> PType.Str,
    "email_opt_in"    -> PType.Bool,
    "push_opt_in"     -> PType.Bool,
    "updated_at"      -> PType.Str,
    "received_at"     -> PType.Str
  )

  private val deletionSchema = schema("customer_id" -> PType.Str, "received_at" -> PType.Str)

  private val identitySchema = schema(
    "key_type"  -> PType.Str,
    "key_value" -> PType.Str,
    "person_id" -> PType.Str
  )

  private def strs[A](rows: IndexedSeq[A])(f: A => String): Vec =
    val values = rows.map(f).toArray
    val nulls  =
      if values.contains(null) then
        values.map(_ == null)
      else
        null
    StrVec(values, nulls)

  private def bools[A](rows: IndexedSeq[A])(f: A => Boolean): Vec = BoolVec(
    rows.map(f).toArray,
    null
  )

  private def optBools[A](rows: IndexedSeq[A])(f: A => Option[Boolean]): Vec =
    val values = rows.map(f)
    BoolVec(
      values.map(_.getOrElse(false)).toArray,
      if values.forall(_.isDefined) then
        null
      else
        values.map(_.isEmpty).toArray
    )

  private def deletionBatch(rows: IndexedSeq[CdpDeletionRequest]): Batch = Batch(
    Array(strs(rows)(_.customerId), strs(rows)(d => timeText(d.receivedSec))),
    rows.size
  )

  private def updateBatch(rows: IndexedSeq[CdpAttributeUpdate]): Batch = Batch(
    Array(
      strs(rows)(_.customerId),
      strs(rows)(_.lifecycleStage),
      optBools(rows)(_.emailOptIn),
      optBools(rows)(_.pushOptIn),
      strs(rows)(u => timeText(u.updatedSec)),
      strs(rows)(u => timeText(u.receivedSec))
    ),
    rows.size
  )

  private def eventBatch(rows: IndexedSeq[CdpEvent]): Batch =
    val amounts = rows.map(_.amount)
    Batch(
      Array(
        strs(rows)(_.eventId),
        strs(rows)(_.anonymousId),
        strs(rows)(_.customerId),
        strs(rows)(_.sessionId),
        strs(rows)(_.source),
        strs(rows)(_.eventType),
        strs(rows)(_.productId),
        DoubleVec(
          amounts.map(_.getOrElse(0.0)).toArray,
          if amounts.forall(_.isDefined) then
            null
          else
            amounts.map(_.isEmpty).toArray
        ),
        strs(rows)(_.currency),
        strs(rows)(e => timeText(e.eventSec)),
        strs(rows)(e => timeText(e.receivedSec)),
        strs(rows)(_.campaignId)
      ),
      rows.size
    )

  private def longs[A](rows: IndexedSeq[A])(f: A => Long): Vec = LongVec(
    PType.Int64,
    rows.map(f).toArray,
    null
  )

  private def orderLineBatch(rows: IndexedSeq[CdpOrderLine]): Batch = Batch(
    Array(
      strs(rows)(_.orderId),
      longs(rows)(_.lineNo.toLong),
      strs(rows)(_.productId),
      longs(rows)(_.quantity.toLong),
      DoubleVec(rows.map(_.unitPrice).toArray, null),
      strs(rows)(l => timeText(l.receivedSec))
    ),
    rows.size
  )

  private def orderUpdateBatch(rows: IndexedSeq[CdpOrderUpdate]): Batch = Batch(
    Array(
      strs(rows)(_.orderId),
      longs(rows)(_.lineNo.toLong),
      strs(rows)(_.status),
      strs(rows)(u => timeText(u.updatedSec)),
      strs(rows)(u => timeText(u.receivedSec))
    ),
    rows.size
  )

  private def productBatch(rows: IndexedSeq[CdpProduct]): Batch = Batch(
    Array(
      strs(rows)(_.productId),
      strs(rows)(_.category),
      strs(rows)(_.brand),
      strs(rows)(_.priceTier),
      longs(rows)(_.listPrice),
      strs(rows)(_.currency),
      strs(rows)(p => timeText(p.updatedSec)),
      strs(rows)(p => timeText(p.receivedSec))
    ),
    rows.size
  )

  private def campaignBatch(rows: IndexedSeq[CdpCampaign]): Batch = Batch(
    Array(
      strs(rows)(_.campaignId),
      strs(rows)(_.channel),
      strs(rows)(_.objective),
      strs(rows)(_.category),
      strs(rows)(c => timeText(c.updatedSec)),
      strs(rows)(c => timeText(c.receivedSec))
    ),
    rows.size
  )

  private def customerBatch(rows: IndexedSeq[CdpCustomer]): Batch = Batch(
    Array(
      strs(rows)(_.customerId),
      strs(rows)(_.email),
      strs(rows)(_.phone),
      strs(rows)(_.country),
      strs(rows)(_.timeZone),
      strs(rows)(_.signupChannel),
      strs(rows)(_.lifecycleStage),
      bools(rows)(_.emailOptIn),
      bools(rows)(_.pushOptIn),
      strs(rows)(c => timeText(c.createdSec))
    ),
    rows.size
  )

  private def identityBatch(rows: IndexedSeq[CdpIdentity]): Batch = Batch(
    Array(strs(rows)(_.keyType), strs(rows)(_.keyValue), strs(rows)(_.personId)),
    rows.size
  )

  // A field as checksum text: null and None are empty
  private def f(v: Any): String =
    v match
      case null =>
        ""
      case Some(x) =>
        x.toString
      case None =>
        ""
      case other =>
        other.toString

  /** Each table's rows as text lines, in the order the checksum reads them */
  def lines(rows: CdpRows): Iterator[String] =
    def event(t: String)(e: CdpEvent): String = e.productIterator.map(f).mkString(s"${t}|", "|", "")
    def row(t: String)(p: Product): String    = p.productIterator.map(f).mkString(s"${t}|", "|", "")
    rows.customers.iterator.map(_.productIterator.map(f).mkString("customers|", "|", "")) ++
      rows.updates.iterator.map(_.productIterator.map(f).mkString("attribute_updates|", "|", "")) ++
      rows
        .deletions
        .iterator
        .map(_.productIterator.map(f).mkString("deletion_requests|", "|", "")) ++
      rows.snapshot.iterator.map(event("snapshot_events")) ++
      rows.stream.iterator.map(event("stream_events")) ++
      rows.identities.iterator.map(_.productIterator.map(f).mkString("identities|", "|", "")) ++
      rows.orderLines.iterator.map(row("order_lines")) ++
      rows.orderUpdates.iterator.map(row("order_updates"))

  /** SHA-256 of the rows of the tables that don't depend on the people */
  def referenceDigest(gen: CdpGen): Array[Byte] =
    val md                               = MessageDigest.getInstance("SHA-256")
    def add(t: String)(p: Product): Unit = md.update(
      p.productIterator.map(f).mkString(s"${t}|", "|", "\n").getBytes(StandardCharsets.UTF_8)
    )
    gen.reference.catalog.foreach(add("products"))
    gen.reference.campaigns.foreach(add("campaigns"))
    md.digest()

  /** SHA-256 of the lines of `rows` */
  def digest(rows: CdpRows): Array[Byte] =
    val md = MessageDigest.getInstance("SHA-256")
    lines(rows).foreach(l => md.update(s"${l}\n".getBytes(StandardCharsets.UTF_8)))
    md.digest()

  /** The dataset checksum: SHA-256 of the block digests in block order */
  def checksum(blockDigests: Seq[Array[Byte]]): String =
    val md = MessageDigest.getInstance("SHA-256")
    blockDigests.foreach(md.update)
    md.digest().map(b => f"${b & 0xff}%02x").mkString

  private def writeBlock(dir: Path, b: Int, rows: CdpRows): Unit =
    def write(table: String, s: Schema, batch: Batch): Unit =
      if batch.size > 0 then
        val path = dir.resolve(table).resolve(f"part-${b}%05d.parquet")
        DataFileWriter.write(path.toString, s, Seq(batch))
    write("customers", customerSchema, customerBatch(rows.customers))
    write("attribute_updates", attributeUpdateSchema, updateBatch(rows.updates))
    write("deletion_requests", deletionSchema, deletionBatch(rows.deletions))
    write("snapshot_events", eventSchema, eventBatch(rows.snapshot))
    write("stream_events", eventSchema, eventBatch(rows.stream))
    write("truth/identities", identitySchema, identityBatch(rows.identities))
    write("order_lines", orderLineSchema, orderLineBatch(rows.orderLines))
    write("order_updates", orderUpdateSchema, orderUpdateBatch(rows.orderUpdates))

  /**
    * Generate the dataset of `params` into `dir`, block by block in parallel, then write its
    * manifest. The folder appears only when complete: blocks go to a temporary sibling that is
    * renamed at the end. Refuses a `dir` that already exists
    */
  def write(
      params: CdpGenParams,
      dir: Path,
      threads: Int = Runtime.getRuntime.availableProcessors()
  ): CdpManifest =
    if Files.exists(dir) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"cdp-bench dataset folder already exists: ${dir}")
    val tmp = dir.resolveSibling(s"${dir.getFileName}.tmp-${System.nanoTime()}")
    Files.createDirectories(tmp)
    val gen                = CdpGen(params)
    val pool               = Executors.newFixedThreadPool(math.max(1, threads))
    given ExecutionContext = ExecutionContext.fromExecutor(pool)
    try
      val results = (0 until params.blocks)
        .grouped(math.max(1, threads) * 2)
        .flatMap { group =>
          val fs = group.map { b =>
            Future {
              val rows = gen.block(b)
              writeBlock(tmp, b, rows)
              val counts = Seq(
                rows.customers.size.toLong,
                rows.updates.size.toLong,
                rows.deletions.size.toLong,
                rows.snapshot.size.toLong,
                rows.stream.size.toLong,
                rows.orderLines.size.toLong,
                rows.orderUpdates.size.toLong,
                rows.identities.size.toLong
              )
              (digest(rows), counts, rows.stats)
            }
          }
          Await.result(Future.sequence(fs), Duration.Inf)
        }
        .toSeq
      val stats = CdpGenStats(params)
      results.foreach(r => stats.merge(r._3))
      val counts = results.map(_._2).reduce((a, b) => a.zip(b).map(_ + _))
      DataFileWriter.write(
        tmp.resolve("products").resolve("part-00000.parquet").toString,
        productSchema,
        Seq(productBatch(gen.reference.catalog))
      )
      DataFileWriter.write(
        tmp.resolve("campaigns").resolve("part-00000.parquet").toString,
        campaignSchema,
        Seq(campaignBatch(gen.reference.campaigns))
      )
      val manifest = CdpManifest(
        params,
        tables.zip(counts) ++
          Seq(
            "products"  -> gen.reference.catalog.size.toLong,
            "campaigns" -> gen.reference.campaigns.size.toLong
          ),
        checksum(results.map(_._1) :+ referenceDigest(gen)),
        stats.observed
      )
      // A table without rows, such as the deletion requests of a small dataset, is one empty file
      Seq(
        "customers"         -> customerSchema,
        "attribute_updates" -> attributeUpdateSchema,
        "deletion_requests" -> deletionSchema,
        "snapshot_events"   -> eventSchema,
        "stream_events"     -> eventSchema,
        "order_lines"       -> orderLineSchema,
        "order_updates"     -> orderUpdateSchema,
        "truth/identities"  -> identitySchema
      ).foreach { (table, s) =>
        val folder = tmp.resolve(table)
        if !Files.exists(folder) then
          Files.createDirectories(folder)
          DataFileWriter.write(folder.resolve("part-00000.parquet").toString, s, Seq.empty)
      }
      Files.writeString(tmp.resolve(manifestFile), toJson(manifest, gen))
      Files.createDirectories(dir.getParent)
      Files.move(tmp, dir, StandardCopyOption.ATOMIC_MOVE)
      manifest
    catch
      case e: Throwable =>
        // The other blocks still write into the folder
        pool.shutdownNow()
        pool.awaitTermination(1, TimeUnit.MINUTES)
        try
          deleteTree(tmp)
        catch
          case d: IOException =>
            e.addSuppressed(d)
        throw e
    finally
      pool.shutdown()
    end try

  end write

  private[cdpbench] def deleteTree(p: Path): Unit =
    if Files.exists(p) then
      val files = Files.walk(p)
      try files.sorted(java.util.Comparator.reverseOrder()).forEach(Files.delete(_))
      finally files.close()

  private def q(s: String): String =
    "\"" +
      s.flatMap {
        case '"' =>
          "\\\""
        case '\\' =>
          "\\\\"
        case c =>
          c.toString
      } + "\""

  private def num(d: Double): String =
    if d == StrictMath.rint(d) && math.abs(d) < 1e15 then
      d.toLong.toString
    else
      java.math.BigDecimal(d).round(java.math.MathContext(6)).stripTrailingZeros.toPlainString

  private def toJson(m: CdpManifest, gen: CdpGen): String =
    val p          = m.params
    val tablesJson = m
      .rows
      .map((t, n) => s"""    ${q(t)}: { "path": ${q(t)}, "rows": ${n} }""")
      .mkString(",\n")
    val observed = m.observed.map((k, v) => s"""    ${q(k)}: ${num(v)}""").mkString(",\n")
    val targets  = CdpGenTargets
      .targets
      .map(t =>
        s"""    { "name": ${q(t.name)}, "value": ${num(t.value)}, "tolerance": ${num(
            t.tolerance
          )}, "source": ${q(t.source)} }"""
      )
      .mkString(",\n")
    val outages = gen
      .outages
      .map((s, e) => s"""    { "start": ${q(timeText(s))}, "end": ${q(timeText(e))} }""")
      .mkString(",\n")
    s"""{
       |  "fixture_id": ${q(m.fixtureId)},
       |  "seed": ${p.seed},
       |  "scale_factor": ${q(p.scaleText)},
       |  "people": ${p.people},
       |  "origin": ${q(timeText(p.originSec))},
       |  "horizon_days": ${p.horizonDays},
       |  "history_days": ${CdpGen.HistoryDays},
       |  "stream_events_per_day": ${p.eventsPerDay},
       |  "out_of_order_group": ${p.outOfOrderGroup},
       |  "delayed_share": ${num(p.delayedShare)},
       |  "delay_sec": ${p.delaySec},
       |  "tail_share": ${num(p.tailShare)},
       |  "deletion_rate": ${num(p.deletionRate)},
       |  "block_people": ${CdpGen.BlockPeople},
       |  "blocks": ${p.blocks},
       |  "checksum": ${q(m.checksum)},
       |  "tables": {
       |${tablesJson}
       |  },
       |  "outages": [
       |${outages}
       |  ],
       |  "observed": {
       |${observed}
       |  },
       |  "targets": [
       |${targets}
       |  ]
       |}
       |""".stripMargin

  end toJson

  /** The manifest of a dataset folder as a JSON object, if it has one */
  def readManifest(dir: Path): Option[JSONObject] =
    val f = dir.resolve(manifestFile)
    if Files.exists(f) then
      JSON.parse(Files.readString(f)) match
        case o: JSONObject =>
          Some(o)
        case _ =>
          throw StatusCode.INVALID_ARGUMENT.newException(s"Not a JSON object: ${f}")
    else
      None

  /** A string field of a manifest */
  def field(m: JSONObject, name: String): Option[String] = m
    .get(name)
    .map {
      case JSONString(s) =>
        s
      case other =>
        other.toJSON
    }

end CdpDataset
