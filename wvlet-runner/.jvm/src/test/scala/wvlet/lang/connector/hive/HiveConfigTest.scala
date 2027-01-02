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
package wvlet.lang.connector.hive

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.connector.DBConnection
import wvlet.lang.connector.codec.JDBCCodec
import wvlet.lang.model.DataType
import wvlet.uni.msgpack.spi.MessagePack
import wvlet.uni.test.UniTest
import wvlet.uni.weaver.Weaver

/** What the Hive connector does without a server. HiveConnectorTest needs one */
class HiveConfigTest extends UniTest:

  private def config(properties: Map[String, Any] = Map.empty, host: Option[String] = Some("h")) =
    HiveConnectorFactory.configOf(
      ConnectorConfig(name = "hv", `type` = "hive", host = host, properties = properties)
    )

  test("should read a connector's settings from the profile") {
    val c = config(
      Map(
        "jdbc"    -> Map("ssl" -> true, "transportMode" -> "http"),
        "session" -> Map("tez.queue.name" -> "etl")
      ),
      Some("example.com:10001")
    )
    c.jdbcUrl shouldBe "jdbc:hive2://example.com:10001/default;ssl=true;transportMode=http"
    c.catalog shouldBe "hv"
    c.jdbcProperties.getProperty("hiveconf:tez.queue.name") shouldBe "etl"
    c.jdbcProperties.getProperty("hiveconf:hive.resultset.use.unique.column.names") shouldBe "false"
    config().port shouldBe HiveConfig.DefaultPort
  }

  test("should read maps whose keys are numbers or truth values") {
    def read(text: String): Any =
      val rs = java
        .lang
        .reflect
        .Proxy
        .newProxyInstance(
          getClass.getClassLoader,
          Array(classOf[java.sql.ResultSet]),
          (_, method, _) =>
            method.getName match
              case "getString" =>
                text
              case other =>
                throw UnsupportedOperationException(other)
        )
        .asInstanceOf[java.sql.ResultSet]
      val p = MessagePack.newPacker()
      JDBCCodec.toJDBCColumnCodec(java.sql.Types.JAVA_OBJECT, "map").pack(p, rs, 1)
      summon[Weaver[Any]].unweave(p.toByteArray)

    read("""{1:"x",2:"y"}""") shouldBe Map(1L -> "x", 2L -> "y")
    read("{true:1,false:null}") shouldBe Map(true -> 1L, false -> null)
    read("""{1:{"a,}":[1.5,{2:"q\"}"}]},-3:{}}""") shouldBe
      Map(1L -> Map("a,}" -> Seq(1.5, Map(2L -> "q\"}"))), -3L -> Map.empty)
    read("""{"1":"x"}""") shouldBe Map("1" -> "x")
    // No JSON in other ways
    read("{1:NaN}") shouldBe "{1:NaN}"
    read("{1:2") shouldBe "{1:2"
  }

  test("should keep the password out of the URL") {
    val c = config().withUser("u").withPassword("secret")
    c.jdbcUrl.contains("secret") shouldBe false
    c.jdbcProperties.getProperty("password") shouldBe "secret"
  }

  test("should refuse settings that can't be read as written") {
    def refused(body: => Any): String =
      val e = intercept[WvletLangException](body)
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage
    refused(config(host = None)) shouldContain "requires 'host'"
    refused(config(host = Some("h:x"))) shouldContain "Invalid port"
    refused(config(Map("session" -> "a=b"))) shouldContain "must be an object"
    // Would start a setting of its own
    refused(config(Map("jdbc" -> Map("ssl" -> "true;principal=x"))).jdbcUrl) shouldContain "ssl"
    refused(config().withSchema("a;b=c").jdbcUrl) shouldContain "schema"
  }

  test("should read the names of Hive's types") {
    def t(name: String) = HiveTypes.typeOf(name).toString
    t("int") shouldBe "int"
    t("array<string>") shouldBe "array(string)"
    t("map<string,array<int>>") shouldBe "map(string,array(int))"
    HiveTypes.toWvlet("struct<a:int,b:array<decimal(10,2)>>") shouldBe
      """struct("a" int,"b" array(decimal(10,2)))"""
    HiveTypes.typeOf("struct<a:int,b:array<decimal(10,2)>>") shouldNotBe DataType.AnyType
    HiveTypes.typeOf("timestamp with local time zone") shouldBe
      DataType.parse("timestamp with time zone")
    HiveTypes.typeOf("uniontype<int,string>") shouldNotBe DataType.StringType
    HiveTypes.columnType("DECIMAL", 10, 2) shouldBe DataType.parse("decimal(10,2)")
    HiveTypes.columnType("VARCHAR", 5, 0) shouldBe DataType.parse("varchar(5)")
    HiveTypes.columnType(null, 0, 0) shouldBe DataType.AnyType
  }

  test("should sum the counters of the jobs in a query's log") {
    val log = Seq(
      "INFO  : Status: DAG finished successfully in 0.55 seconds",
      "INFO  :    NUM_SUCCEEDED_TASKS: 2",
      "INFO  :    TOTAL_LAUNCHED_TASKS: 3",
      "INFO  :    INPUT_RECORDS_PROCESSED: 10",
      "INFO  :    INPUT_SPLIT_LENGTH_BYTES: 98",
      "INFO  :    NUM_SUCCEEDED_TASKS: 1",
      "INFO  :    TOTAL_LAUNCHED_TASKS: 1"
    )
    val stats = HiveQueryLog.statsOf(log, 700)
    stats.splitsCompleted shouldBe Some(3)
    stats.splitsTotal shouldBe Some(4)
    stats.rowsProcessed shouldBe Some(10L)
    stats.bytesProcessed shouldBe Some(98L)
    stats.elapsedMs shouldBe Some(700L)
    HiveQueryLog.statsOf(Nil, 5).splitsTotal shouldBe None
  }

  test("should refuse to create a table that Hive would read as empty") {
    Seq(
      "create table `__wv_t` as\nselect 1 as a",
      "-- a comment\ncreate table if not exists `default`.`_t` (a int)",
      "CREATE EXTERNAL TABLE default.`_t`(a int)"
    ).foreach { sql =>
      intercept[WvletLangException](HiveConnector.checkVisible(sql)).statusCode shouldBe
        StatusCode.NOT_IMPLEMENTED
    }
    Seq(
      "create table t_1 as select 1 as `_a`",
      "create table if not exists `default`.t (`_a` int)",
      "drop table if exists `__wv_t`",
      "select 'create table _t'"
    ).foreach(HiveConnector.checkVisible)
  }

  test("should hide the secrets of the driver's options") {
    val c = HiveConfig("h")
      .withPassword("p1")
      .withDriverOptions(Map("sslTrustStore" -> "/x.jks", "trustStorePassword" -> "s3cret"))
    val message = c.hideSecrets(s"Could not open ${c.jdbcUrl}")
    message shouldContain "sslTrustStore=/x.jks"
    message shouldContain "trustStorePassword=***"
    message shouldNotContain "s3cret"
  }

  /** A session of a server, which fails every statement once the server dropped it */
  private class StubSession:
    @volatile
    var isDropped = false

    var checks   = 0
    var isClosed = false

    private def proxy[A](c: Class[A])(answer: PartialFunction[String, Any]): A = c.cast(
      java
        .lang
        .reflect
        .Proxy
        .newProxyInstance(
          getClass.getClassLoader,
          Array[Class[?]](c),
          (_, method, _) =>
            answer
              .applyOrElse(
                method.getName,
                _ =>
                  if method.getReturnType == classOf[Boolean] then
                    false
                  else
                    null
              )
              .asInstanceOf[AnyRef]
        )
    )

    private val statement =
      proxy(classOf[java.sql.Statement]) { case "executeUpdate" =>
        if isDropped then
          throw java.sql.SQLException("Invalid SessionHandle")
        1
      }

    val connection =
      proxy(classOf[java.sql.Connection]) {
        case "createStatement" =>
          statement
        case "isClosed" =>
          isClosed
        case "isValid" =>
          checks += 1
          !isDropped
        case "close" =>
          isClosed = true
          null
      }

  end StubSession

  test("should open another session after the server dropped the shared one") {
    given QueryProgressMonitor = QueryProgressMonitor.noOp
    val sessions               = scala.collection.mutable.ListBuffer.empty[StubSession]
    val hive                   =
      new HiveConnector(config(), WorkEnv()):
        private[connector] override def newConnection: DBConnection =
          sessions += StubSession()
          DBConnection(sessions.last.connection)
    hive.executeUpdate("insert into t values (1)") shouldBe 1
    hive.executeUpdate("insert into t values (2)") shouldBe 1
    // Not checked while statements succeed
    sessions.map(_.checks).toList shouldBe List(0)

    sessions.head.isDropped = true
    intercept[java.sql.SQLException](hive.executeUpdate("insert into t values (3)"))
    hive.executeUpdate("insert into t values (3)") shouldBe 1
    sessions.map(_.isClosed).toList shouldBe List(true, false)
  }

end HiveConfigTest
