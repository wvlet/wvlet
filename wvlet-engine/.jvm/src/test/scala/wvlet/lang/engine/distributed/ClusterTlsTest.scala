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
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.WvletEngine
import wvlet.uni.test.UniTest

import java.io.File
import java.net.URI
import java.nio.file.Files
import java.nio.file.Path
import java.security.KeyStore
import java.security.cert.X509Certificate
import java.util.Base64
import java.util.concurrent.TimeUnit
import javax.net.ssl.SSLSocket

/** An [[HttpCluster]] whose connections are encrypted */
class ClusterTlsTest extends UniTest:
  private val token = ClusterToken("tls-token")

  private lazy val dir: Path = Files.createTempDirectory("cluster-tls")

  override def afterAll: Unit = Option(dir.toFile.listFiles).foreach { fs =>
    fs.foreach(_.delete())
    dir.toFile.delete()
  }

  private def pem(kind: String, bytes: Array[Byte]): String =
    s"-----BEGIN ${kind}-----\n${Base64
        .getMimeEncoder(64, "\n".getBytes)
        .encodeToString(bytes)}\n-----END ${kind}-----\n"

  // Self-signed, so that the certificate is also the authority to trust
  private def certificate(name: String, san: String, keyAlgorithm: String): ClusterTlsConfig =
    val store = dir.resolve(s"${name}.p12").toFile
    val log   = dir.resolve(s"${name}.log").toFile
    val p     = ProcessBuilder(
      s"${System.getProperty("java.home")}${File.separator}bin${File.separator}keytool",
      "-genkeypair",
      "-alias",
      "k",
      "-keyalg",
      keyAlgorithm,
      "-dname",
      s"CN=${name}",
      "-ext",
      s"san=${san}",
      "-validity",
      "2",
      "-storetype",
      "PKCS12",
      "-storepass",
      "changeit",
      "-keystore",
      store.getPath
    ).redirectErrorStream(true).redirectOutput(log).start()
    p.waitFor(60, TimeUnit.SECONDS) shouldBe true
    if p.exitValue() != 0 then
      fail(Files.readString(log.toPath))
    val ks   = KeyStore.getInstance(store, "changeit".toCharArray)
    val cert = dir.resolve(s"${name}.crt")
    val key  = dir.resolve(s"${name}.key")
    Files.writeString(cert, pem("CERTIFICATE", ks.getCertificate("k").getEncoded))
    Files.writeString(key, pem("PRIVATE KEY", ks.getKey("k", "changeit".toCharArray).getEncoded))
    ClusterTlsConfig(cert.toString, key.toString, Some(cert.toString))

  end certificate

  private lazy val local = certificate("local", "ip:127.0.0.1", "EC")
  private lazy val rsa   = certificate("rsa", "ip:127.0.0.1", "RSA")
  private lazy val other = certificate("other", "dns:other.example", "EC")

  private val engine: WvletEngine =
    val e = WvletEngine(baseDir = "spec/tpch")
    EngineTPCHBench
      .tables
      .foreach(t => e.catalog.registerParquet(t, s"spec/tpch/data/${t}.parquet"))
    e

  private def withCluster(c: ClusterTlsConfig)(f: (HttpCluster, String) => Unit): Unit =
    val cluster = HttpCluster(
      engine,
      ClusterOptions().withLiveSizing(true).withHeartbeatMillis(20),
      "127.0.0.1",
      0,
      token,
      Some(ClusterTls(c))
    )
    try f(cluster, s"https://127.0.0.1:${cluster.boundPort}")
    finally cluster.close()

  private def worker(id: String, uri: String, tls: Option[ClusterTls]): HttpClusterWorker =
    HttpClusterWorker(
      id,
      WvletEngine(),
      uri,
      "127.0.0.1",
      0,
      "127.0.0.1",
      token,
      ClusterOptions().withSlots(2).withHeartbeatMillis(20),
      None,
      tls
    )

  private def lease(uri: String, tls: Option[ClusterTls]): Unit = HttpCoordinatorClient(
    uri,
    token,
    timeoutMillis = 5_000,
    tls = tls
  ).lease("w", leafOnly = false, 0, LeaseCall(1, 1))

  private def message(e: Throwable): String = Iterator
    .iterate(e)(_.getCause)
    .takeWhile(_ != null)
    .map(_.toString)
    .mkString("; ")

  test("should run a query over encrypted connections") {
    val compiler = Compiler(
      CompilerOptions(sourceFolders = List("spec/tpch"), workEnv = WorkEnv("spec/tpch"))
    )
    val unit      = compiler.localCompilationUnits.find(_.sourceFile.fileName == "q3.wv").get
    val result    = compiler.compileSingleUnit(unit)
    given Context = result.context
    val q         = GenSQL.expand(EngineTPCHBench.queryOf(unit).get, summon[Context])
    withCluster(local) { (cluster, uri) =>
      val workers = Seq("w1", "w2").map(worker(_, uri, Some(ClusterTls(local))))
      try
        workers.foreach(_.info.address shouldContain "https://")
        val e = engine.withAccelerator(ClusterAccelerator(cluster))
        e.execute(q).toExternalRows().map(_.mkString("|")).sorted shouldBe
          engine.execute(q).toExternalRows().map(_.mkString("|")).sorted
        cluster.stats.tasks.get() > 0 shouldBe true
      finally
        workers.foreach(_.close())
    }
  }

  test("should refuse callers that don't trust the certificate or speak plain HTTP") {
    withCluster(local) { (_, uri) =>
      lease(uri, Some(ClusterTls(local)))
      message(intercept[CoordinatorUnreachable](lease(uri, None))) shouldContain "certif"
      message(intercept[CoordinatorUnreachable](lease(uri, Some(ClusterTls(rsa))))) shouldContain
        "certif"
      intercept[CoordinatorUnreachable](lease(uri.replace("https", "http"), None))
    }
  }

  test("should refuse a certificate of another host") {
    withCluster(other) { (_, uri) =>
      message(intercept[CoordinatorUnreachable](lease(uri, Some(ClusterTls(other))))) shouldContain
        "127.0.0.1"
    }
  }

  test("should refuse a worker that would serve its pages unencrypted") {
    withCluster(local) { (cluster, uri) =>
      val e = intercept[WvletLangException] {
        HttpCoordinatorClient(uri, token, tls = Some(ClusterTls(local))).register(
          WorkerRegistration(WorkerInfo("w1", "http://127.0.0.1:1"), 1, 1)
        )
      }
      e.getMessage shouldContain "uses TLS"
      cluster.coordinator.liveWorkers shouldBe 0
      intercept[WvletLangException](worker("w2", uri, None)).getMessage shouldContain
        ClusterTlsConfig.CertEnv
      intercept[WvletLangException] {
        worker("w3", "http://127.0.0.1:1", Some(ClusterTls(local)))
      }.getMessage shouldContain "https"
    }
  }

  test("should refuse a worker whose certificate is for another host") {
    val trustsBoth = dir.resolve("trusts-both.crt")
    Files.writeString(
      trustsBoth,
      Files.readString(Path.of(local.cert)) + Files.readString(Path.of(other.cert))
    )
    withCluster(local.withCa(trustsBoth.toString)) { (cluster, uri) =>
      val e = intercept[WvletLangException] {
        worker("w1", uri, Some(ClusterTls(other.withCa(local.cert))))
      }
      e.getMessage shouldContain "The certificate of worker w1 isn't valid"
      e.getMessage shouldContain "--advertise"
      cluster.coordinator.liveWorkers shouldBe 0
    }
  }

  test("should fail a page fetch from a worker whose certificate became invalid") {
    val server = WorkerServer(
      _ => Left(false),
      "127.0.0.1",
      0,
      token,
      10,
      tls = Some(ClusterTls(rsa))
    )
    try
      val w = WorkerInfo("w1", s"https://127.0.0.1:${server.boundPort}")
      for blocking <- Seq(true, false) do
        def fetch(c: ClusterTlsConfig) = HttpPageTransport(token, 10, Some(ClusterTls(c)), blocking)
          .fetcher(w, ProducerTask("q1", 0, 0), 1, "c")
          .fetch(0, 0, 100)
        fetch(rsa) shouldBe FetchResult.Pages(IndexedSeq.empty, 0, false)
        intercept[WvletLangException](fetch(local)).getMessage shouldContain
          "certificate of worker w1"
    finally
      server.close()
  }

  test("should not resume a session with an authority that was removed") {
    val ca = dir.resolve("changing-ca.crt")
    Files.writeString(ca, Files.readString(Path.of(rsa.cert)))
    withCluster(rsa) { (_, uri) =>
      val tls = ClusterTls(local.withCa(ca.toString), reloadMillis = 0)
      // Each client opens a connection of its own
      lease(uri, Some(tls))
      Files.writeString(ca, Files.readString(Path.of(local.cert)))
      message(intercept[CoordinatorUnreachable](lease(uri, Some(tls)))) shouldContain "certif"
    }
  }

  test("should serve a renewed certificate without a restart") {
    val renewed = ClusterTlsConfig(
      dir.resolve("renewed.crt").toString,
      dir.resolve("renewed.key").toString
    )
    def install(cert: String, key: String): Unit =
      Files.writeString(Path.of(renewed.cert), Files.readString(Path.of(cert)))
      Files.writeString(Path.of(renewed.key), Files.readString(Path.of(key)))
    install(local.cert, local.key)
    val server = ClusterHttp.Server(
      "127.0.0.1",
      0,
      token,
      "test",
      (_, _, _, _) => ClusterHttp.Reply(200, Array.emptyByteArray),
      tls = Some(ClusterTls(renewed, reloadMillis = 0))
    )
    val both = dir.resolve("both.crt")
    Files.writeString(
      both,
      Files.readString(Path.of(local.cert)) + Files.readString(Path.of(rsa.cert))
    )
    val trusting         = ClusterTls(local.withCa(both.toString)).context
    def served(): String =
      val s = trusting
        .getSocketFactory
        .createSocket("127.0.0.1", server.boundPort)
        .asInstanceOf[SSLSocket]
      try
        s.setSoTimeout(10_000)
        s.startHandshake()
        s.getSession
          .getPeerCertificates
          .head
          .asInstanceOf[X509Certificate]
          .getSubjectX500Principal
          .getName
      finally
        s.close()
    try
      served() shouldBe "CN=local"
      // The certificate is replaced before its key
      install(rsa.cert, local.key)
      served() shouldBe "CN=local"
      install(rsa.cert, rsa.key)
      served() shouldBe "CN=rsa"
    finally
      server.close()
  }

  test("should explain files it can't use") {
    def error(c: ClusterTlsConfig): String =
      val e = intercept[WvletLangException](ClusterTls(c))
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage
    error(local.withKey(rsa.key)) shouldContain "isn't the one of the certificate"
    error(local.withKey(local.cert)) shouldContain "openssl pkcs8"
    error(local.withCert(local.key)) shouldContain local.key
    error(local.withCa(s"${local.cert}.missing")) shouldContain ".missing"
  }

  test("should read the file names from the environment") {
    import ClusterTlsConfig.*
    fromEnv(Map(CaEnv -> "")) shouldBe None
    fromEnv(Map(CertEnv -> "c", KeyEnv -> "k", CaEnv -> "")) shouldBe
      Some(ClusterTlsConfig("c", "k"))
    fromEnv(Map(CertEnv -> "c", KeyEnv -> "k", CaEnv -> "a")).flatMap(_.ca) shouldBe Some("a")
    Seq(Map(CertEnv -> "c"), Map(KeyEnv -> "k"), Map(CaEnv -> "a")).foreach { e =>
      intercept[WvletLangException](fromEnv(e)).statusCode shouldBe StatusCode.INVALID_ARGUMENT
    }
  }

end ClusterTlsTest
