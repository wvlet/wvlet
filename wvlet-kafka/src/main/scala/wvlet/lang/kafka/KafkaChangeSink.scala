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
package wvlet.lang.kafka

import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.Producer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.KafkaException
import org.apache.kafka.common.serialization.StringSerializer
import wvlet.lang.engine.catalog.lstore.git.GitHubHttp
import wvlet.lang.api.StatusCode
import wvlet.lang.cli.WvletChangeFormat
import wvlet.lang.cli.WvletChangeSink
import wvlet.lang.cli.WvletChangeSinkProvider

import java.io.FileInputStream
import java.net.URLDecoder
import java.time.Duration
import java.util.Properties
import java.util.concurrent.ExecutionException
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** Registers [[KafkaChangeSink]] for `kafka://` URIs of `wvlet changes --sink` */
class KafkaChangeSinkProvider extends WvletChangeSinkProvider:
  override def scheme: String = "kafka"

  override def open(uri: String, table: String): WvletChangeSink = KafkaChangeSink.open(uri, table)

/**
  * Sends each transaction's lines to a Kafka topic, one record per line keyed by the table name, so
  * that one partition holds the table's changes in commit order. The producer is idempotent with
  * `acks=all`, and [[send]] returns only after every record of the transaction is acknowledged
  */
class KafkaChangeSink(producer: Producer[String, String], topic: String, key: String)
    extends WvletChangeSink:
  override def defaultFormat: WvletChangeFormat = WvletChangeFormat.Debezium

  override def send(lines: Seq[String]): Unit =
    def failed(cause: Throwable) = StatusCode
      .QUERY_EXECUTION_FAILURE
      .newException(s"Kafka didn't accept the changes for ${topic}: ${cause}", cause)
    try
      val acks = lines.map(l => producer.send(ProducerRecord(topic, key, l)))
      producer.flush()
      acks.foreach(_.get())
    catch
      case e: ExecutionException =>
        throw failed(e.getCause)
      // A send that can't start, such as one that waited too long for the topic's metadata
      case e: (KafkaException | IllegalStateException) =>
        throw failed(e)

  override def close(): Unit = producer.close(Duration.ofSeconds(10))

end KafkaChangeSink

object KafkaChangeSink:
  /**
    * The bootstrap servers, the topic, and the producer properties of
    * `kafka://<host:port>[,<host:port>...]/<topic>[?<property>=<value>&...]`. `config=<file>` reads
    * more properties (credentials, for one) from a properties file, so they stay off the command
    * line
    */
  def parse(uri: String): (String, String, Map[String, String]) =
    val rest            = uri.stripPrefix("kafka://")
    val (target, query) =
      rest.indexOf('?') match
        case -1 =>
          (rest, "")
        case i =>
          (rest.take(i), rest.drop(i + 1))
    val (servers, topic) =
      target.indexOf('/') match
        case -1 =>
          ("", "")
        case i =>
          (target.take(i), target.drop(i + 1))
    if !uri.startsWith("kafka://") || servers.isEmpty || topic.isEmpty || topic.contains('/') then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"A Kafka sink is kafka://<host:port>[,<host:port>...]/<topic>[?<property>=<value>]: ${GitHubHttp
              .shown(uri)}"
        )
    def decode(s: String) = URLDecoder.decode(s, "UTF-8")
    val props             =
      query
        .split('&')
        .filter(_.nonEmpty)
        .map { kv =>
          kv.indexOf('=') match
            case -1 =>
              decode(kv) -> ""
            case i =>
              decode(kv.take(i)) -> decode(kv.drop(i + 1))
        }
        .toMap
    (servers, topic, props)

  end parse

  /** The producer properties of a sink to `servers`, with `props` and the file `config` names */
  def properties(servers: String, props: Map[String, String]): Properties =
    val p = Properties()
    props
      .get("config")
      .foreach { f =>
        try
          Using.resource(FileInputStream(f))(p.load)
        catch
          case e: java.io.IOException =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"Can't read the Kafka properties file ${f}: ${e.getMessage}", e)
      }
    (props - "config").foreach((k, v) => p.setProperty(k, v))
    // The pack carries no codec jars but gzip's, which the JDK has
    Option(p.getProperty(ProducerConfig.COMPRESSION_TYPE_CONFIG))
      .filterNot(c => c == "none" || c == "gzip")
      .foreach { c =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"The Kafka sink writes uncompressed or gzip records, not ${c}")
      }
    p.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, servers)
    p.setProperty(ProducerConfig.ACKS_CONFIG, "all")
    p.setProperty(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
    p.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    p.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    p

  /** A sink of the changes of `table` to the topic of `uri` */
  def open(uri: String, table: String): KafkaChangeSink =
    val (servers, topic, props) = parse(uri)
    val producer                =
      try
        KafkaProducer[String, String](properties(servers, props))
      catch
        case e: KafkaException =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"Can't start a Kafka producer for ${topic}: ${e.getMessage}", e)
    KafkaChangeSink(producer, topic, keyOf(table))

  /** The record key of `table`: one key per table however it is spelled, so one partition */
  def keyOf(table: String): String = table.toLowerCase.stripPrefix("main.")

end KafkaChangeSink
