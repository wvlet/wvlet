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

import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.MockProducer
import org.apache.kafka.common.KafkaException
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.cli.WvletChangeFormat
import wvlet.lang.cli.WvletChangeSink
import wvlet.uni.test.UniTest

import java.time.Duration
import java.util.Properties
import scala.jdk.CollectionConverters.*

/** `wvlet store changes --sink kafka://`: one record per line, keyed by the table */
class KafkaChangeSinkTest extends UniTest:
  private def mock(autoComplete: Boolean = true) = MockProducer[String, String](
    autoComplete,
    null,
    StringSerializer(),
    StringSerializer()
  )

  test("should send each line as a record keyed by the table and flush before returning") {
    val p    = mock()
    val sink = KafkaChangeSink(p, "cdc", "orders")
    sink.defaultFormat shouldBe WvletChangeFormat.Debezium
    sink.send(Seq("{\"op\":\"c\"}", "{\"op\":\"d\"}"))
    p.history().asScala.map(r => (r.topic(), r.key(), r.value())) shouldBe
      Seq(("cdc", "orders", "{\"op\":\"c\"}"), ("cdc", "orders", "{\"op\":\"d\"}"))
    p.flushed() shouldBe true
  }

  test("should fail when Kafka rejects a record, so the subscription stays") {
    val p = mock()
    p.sendException = KafkaException("broker down")
    intercept[WvletLangException](KafkaChangeSink(p, "cdc", "orders").send(Seq("{}")))
      .statusCode shouldBe StatusCode.QUERY_EXECUTION_FAILURE
  }

  test("should read servers, the topic, and producer properties from the URI") {
    KafkaChangeSink.parse("kafka://a:9092,b:9092/cdc.orders?client.id=wv&linger.ms=5") shouldBe
      ("a:9092,b:9092", "cdc.orders", Map("client.id" -> "wv", "linger.ms" -> "5"))
    Seq("kafka://a:9092", "kafka:///t", "kafka://a:9092/t/x").foreach { u =>
      intercept[WvletLangException](KafkaChangeSink.parse(u)).statusCode shouldBe
        StatusCode.INVALID_ARGUMENT
    }
    // The properties may hold a password
    val message =
      intercept[WvletLangException](
        KafkaChangeSink.parse("kafka://user:secret@a:9092?ssl.key.password=secret")
      ).getMessage
    message shouldContain "kafka://a:9092"
    message shouldNotContain "secret"
    intercept[WvletLangException](WvletChangeSink.open("user:secret@a:9092/t", "t"))
      .getMessage shouldNotContain "secret"
    val props = KafkaChangeSink.properties("a:9092", Map("acks" -> "0"))
    // At least once needs every replica's acknowledgement, whatever the URI says
    props.getProperty("acks") shouldBe "all"
    props.getProperty("enable.idempotence") shouldBe "true"
    // Codecs whose jars the pack leaves out, and unreadable files, fail before any send
    intercept[WvletLangException](
      KafkaChangeSink.properties("a:9092", Map("compression.type" -> "zstd"))
    ).statusCode shouldBe StatusCode.INVALID_ARGUMENT
    intercept[WvletLangException](
      KafkaChangeSink.properties("a:9092", Map("config" -> "target/no-such.properties"))
    ).statusCode shouldBe StatusCode.INVALID_ARGUMENT
    intercept[WvletLangException](KafkaChangeSink.open("kafka://a:9092/t?retries=0", "orders"))
      .statusCode shouldBe StatusCode.INVALID_ARGUMENT
    Seq("orders", "Orders", "main.orders").map(KafkaChangeSink.keyOf).distinct shouldBe
      Seq("orders")
  }

  test("should be found for kafka:// URIs through the shared sink registry") {
    val sink = WvletChangeSink.open("kafka://127.0.0.1:1/cdc?max.block.ms=100", "orders")
    try sink.isInstanceOf[KafkaChangeSink] shouldBe true
    finally sink.close()
  }

  // Needs a broker: KAFKA_BOOTSTRAP_SERVERS=localhost:9092, e.g. docker run -p 9092:9092 apache/kafka
  test("should deliver records a consumer reads back from a real broker", Integration) {
    val servers = sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", "")
    if servers.isEmpty then
      skip("KAFKA_BOOTSTRAP_SERVERS is not set")
    val topic = s"wvlet-changes-${System.nanoTime()}"
    val sink  = WvletChangeSink.open(s"kafka://${servers}/${topic}", "orders")
    try sink.send(Seq("{\"op\":\"c\",\"n\":1}", "{\"op\":\"c\",\"n\":2}"))
    finally sink.close()
    val props = Properties()
    props.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, servers)
    props.setProperty(ConsumerConfig.GROUP_ID_CONFIG, topic)
    props.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
    val consumer = KafkaConsumer[String, String](props, StringDeserializer(), StringDeserializer())
    try
      consumer.subscribe(java.util.List.of(topic))
      val got = Seq.newBuilder[(String, String)]
      val end = System.currentTimeMillis() + 30000
      while got.knownSize < 2 && System.currentTimeMillis() < end do
        consumer.poll(Duration.ofMillis(500)).asScala.foreach(r => got += r.key() -> r.value())
      got.result() shouldBe
        Seq("orders" -> "{\"op\":\"c\",\"n\":1}", "orders" -> "{\"op\":\"c\",\"n\":2}")
    finally
      consumer.close()
  }

end KafkaChangeSinkTest
