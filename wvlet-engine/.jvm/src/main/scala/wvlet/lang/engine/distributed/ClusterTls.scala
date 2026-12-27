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
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.log.LogSupport

import java.io.ByteArrayInputStream
import java.net.Socket
import java.nio.charset.StandardCharsets
import java.security.KeyFactory
import java.security.KeyStore
import java.security.Principal
import java.security.PrivateKey
import java.security.Signature
import java.security.cert.CertificateFactory
import java.security.cert.X509Certificate
import java.security.spec.PKCS8EncodedKeySpec
import java.util.Base64
import java.util.concurrent.atomic.AtomicBoolean
import javax.net.ssl.SSLContext
import javax.net.ssl.SSLEngine
import javax.net.ssl.TrustManager
import javax.net.ssl.TrustManagerFactory
import javax.net.ssl.X509ExtendedKeyManager
import javax.net.ssl.X509ExtendedTrustManager

import scala.jdk.CollectionConverters.*
import scala.util.Try
import scala.util.control.NonFatal

/**
  * The PEM files with which a process of a cluster encrypts its connections.
  *
  * @param cert
  *   The certificate the process serves, for the host name others reach it by, followed by any
  *   intermediate certificates
  * @param key
  *   Its private key (PKCS #8, not encrypted)
  * @param ca
  *   The certificate authorities that sign the other processes' certificates; None for those the
  *   JVM trusts
  */
case class ClusterTlsConfig(cert: String, key: String, ca: Option[String] = None):
  def withCert(cert: String): ClusterTlsConfig = copy(cert = cert)
  def withKey(key: String): ClusterTlsConfig   = copy(key = key)
  def withCa(ca: String): ClusterTlsConfig     = copy(ca = Some(ca))
  def noCa(): ClusterTlsConfig                 = copy(ca = None)

object ClusterTlsConfig:
  final val CertEnv = "WVLET_CLUSTER_TLS_CERT"
  final val KeyEnv  = "WVLET_CLUSTER_TLS_KEY"
  final val CaEnv   = "WVLET_CLUSTER_TLS_CA"

  /** The files the environment names; None when it names none */
  def fromEnv(env: Map[String, String] = sys.env): Option[ClusterTlsConfig] =
    def get(name: String) = env.get(name).filter(_.nonEmpty)
    (get(CertEnv), get(KeyEnv), get(CaEnv)) match
      case (Some(cert), Some(key), ca) =>
        Some(ClusterTlsConfig(cert, key, ca))
      case (None, None, None) =>
        None
      case _ =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"TLS on the cluster ports needs both ${CertEnv} and ${KeyEnv}")

/**
  * The TLS context of a process that serves and calls others with the files of `config`. It reads
  * them again after `reloadMillis`, so renewed certificates apply to new connections without a
  * restart; while they can't be read, or the key isn't the certificate's, it keeps the last ones
  */
final class ClusterTls(config: ClusterTlsConfig, reloadMillis: Long = 10_000) extends LogSupport:
  import ClusterTls.*

  private val reading = AtomicBoolean(false)

  @volatile
  private var last = Files.read(config, 0)

  // A handshake takes the certificate and the key of the alias it chose in separate calls
  @volatile
  private var previous = last

  @volatile
  private var readAt = System.nanoTime()

  @volatile
  private var failing = false

  private def files: Files =
    if System.nanoTime() - readAt > reloadMillis * 1_000_000L && reading.compareAndSet(false, true)
    then
      try
        val f = Files.read(config, last.version + 1)
        if !f.sameAs(last) then
          previous = last
          last = f
          // A resumed session would skip the check against the new authorities
          val sessions = context.getClientSessionContext
          sessions
            .getIds
            .asScala
            .foreach(id => Option(sessions.getSession(id)).foreach(_.invalidate()))
        failing = false
      catch
        case NonFatal(e) =>
          if !failing then
            warn(s"Keeping the cluster certificates read before: ${e.getMessage}")
          failing = true
      finally
        readAt = System.nanoTime()
        reading.set(false)
    last

  /** Read changed files, for callers whose connection may resume a session without a handshake */
  def refresh(): Unit = files

  private def filesOf(alias: String): Files =
    if previous.alias == alias then
      previous
    else
      last

  private object Keys extends X509ExtendedKeyManager:
    private def aliasFor(keyType: String): String =
      val f = files
      // Named by the key's algorithm; TLS 1.2 names some by the key exchange (e.g. EC_EC)
      if keyType == f.key.getAlgorithm || keyType.startsWith(s"${f.key.getAlgorithm}_") then
        f.alias
      else
        null

    override def chooseEngineServerAlias(
        keyType: String,
        issuers: Array[Principal],
        engine: SSLEngine
    ): String = aliasFor(keyType)

    def chooseServerAlias(keyType: String, issuers: Array[Principal], socket: Socket): String =
      aliasFor(keyType)

    def getServerAliases(keyType: String, issuers: Array[Principal]): Array[String] =
      Option(aliasFor(keyType)).toArray

    // Processes know each other by the cluster token, not by client certificates
    def getClientAliases(keyType: String, issuers: Array[Principal]): Array[String] = Array.empty
    def chooseClientAlias(
        keyType: Array[String],
        issuers: Array[Principal],
        socket: Socket
    ): String = null

    def getCertificateChain(alias: String): Array[X509Certificate] = filesOf(alias).chain.toArray
    def getPrivateKey(alias: String): PrivateKey                   = filesOf(alias).key

  end Keys

  private object Trust extends X509ExtendedTrustManager:
    private def refuse(): Nothing =
      throw java.security.cert.CertificateException("Client certificates are not used")

    // The engine or socket says which host name to check the certificate for
    override def checkServerTrusted(
        chain: Array[X509Certificate],
        authType: String,
        engine: SSLEngine
    ): Unit = files.trust.checkServerTrusted(chain, authType, engine)

    override def checkServerTrusted(
        chain: Array[X509Certificate],
        authType: String,
        socket: Socket
    ): Unit = files.trust.checkServerTrusted(chain, authType, socket)

    def checkServerTrusted(chain: Array[X509Certificate], authType: String): Unit = files
      .trust
      .checkServerTrusted(chain, authType)

    override def checkClientTrusted(
        chain: Array[X509Certificate],
        authType: String,
        engine: SSLEngine
    ): Unit = refuse()

    override def checkClientTrusted(
        chain: Array[X509Certificate],
        authType: String,
        socket: Socket
    ): Unit = refuse()

    def checkClientTrusted(chain: Array[X509Certificate], authType: String): Unit = refuse()
    def getAcceptedIssuers: Array[X509Certificate] = files.trust.getAcceptedIssuers

  end Trust

  val context: SSLContext =
    val c = SSLContext.getInstance("TLS")
    c.init(Array(Keys), Array[TrustManager](Trust), null)
    c

end ClusterTls

object ClusterTls:
  def isHttps(uri: String): Boolean = uri.regionMatches(true, 0, "https://", 0, 8)

  /** What is wrong with the peer's certificate, when that is why a request failed */
  def certificateError(e: Throwable): Option[String] =
    Iterator
      .iterate(e)(_.getCause)
      .takeWhile(_ != null)
      .take(20)
      .collect { case c: java.security.GeneralSecurityException =>
        c.getMessage
      }
      .toSeq
      .lastOption

  private final case class Files(
      version: Int,
      chain: IndexedSeq[X509Certificate],
      key: PrivateKey,
      authorities: IndexedSeq[X509Certificate],
      trust: X509ExtendedTrustManager
  ):
    def alias: String = s"wvlet-${version}"

    def sameAs(o: Files): Boolean =
      chain == o.chain && authorities == o.authorities &&
        key.getEncoded.sameElements(o.key.getEncoded)

  private object Files:
    def read(c: ClusterTlsConfig, version: Int): Files =
      val chain = certificates(c.cert)
      val key   = privateKey(c.key)
      if !signsFor(key, chain.head) then
        throw invalid(s"The private key in ${c.key} isn't the one of the certificate in ${c.cert}")
      val authorities = c.ca.fold(IndexedSeq.empty)(certificates)
      Files(version, chain, key, authorities, trustManager(authorities))

  private def invalid(msg: String) = StatusCode.INVALID_ARGUMENT.newException(msg)

  private def readPem(path: String): String =
    try
      FileSystem.readString(IOPath.parse(path))
    catch
      case NonFatal(e) =>
        throw invalid(s"Can't read ${path}: ${e.getMessage}")

  private def certificates(path: String): IndexedSeq[X509Certificate] =
    val pem   = readPem(path)
    val certs =
      try
        CertificateFactory
          .getInstance("X.509")
          .generateCertificates(ByteArrayInputStream(pem.getBytes(StandardCharsets.UTF_8)))
          .asScala
          .collect { case c: X509Certificate =>
            c
          }
          .toIndexedSeq
      catch
        case e: java.security.cert.CertificateException =>
          throw invalid(s"${path} isn't a PEM certificate: ${e.getMessage}")
    if certs.isEmpty then
      throw invalid(s"${path} has no certificate")
    certs

  private val KeyBlock =
    "(?s)-----BEGIN PRIVATE KEY-----(.+?)-----END PRIVATE KEY-----".r.unanchored

  // Errors never quote the file
  private def privateKey(path: String): PrivateKey =
    readPem(path) match
      case KeyBlock(body) =>
        Try(PKCS8EncodedKeySpec(Base64.getMimeDecoder.decode(body)))
          .toOption
          .flatMap(spec =>
            Iterator("RSA", "EC", "EdDSA")
              .flatMap(a => Try(KeyFactory.getInstance(a).generatePrivate(spec)).toOption)
              .nextOption()
          )
          .getOrElse(throw invalid(s"The private key in ${path} isn't an RSA, EC, or EdDSA key"))
      case _ =>
        throw invalid(
          s"${path} has no unencrypted PKCS #8 private key (BEGIN PRIVATE KEY). Convert another " +
            "kind with: openssl pkcs8 -topk8 -nocrypt -in <key> -out <new key>"
        )

  private def signsFor(key: PrivateKey, cert: X509Certificate): Boolean =
    val algorithm =
      key.getAlgorithm match
        case "RSA" =>
          "SHA256withRSA"
        case "EC" =>
          "SHA256withECDSA"
        case other =>
          other
    val data = "wvlet".getBytes(StandardCharsets.UTF_8)
    Try {
      val s = Signature.getInstance(algorithm)
      s.initSign(key)
      s.update(data)
      val signed = s.sign()
      s.initVerify(cert.getPublicKey)
      s.update(data)
      s.verify(signed)
    }.getOrElse(false)

  // Without authorities, those the JVM trusts
  private def trustManager(authorities: IndexedSeq[X509Certificate]): X509ExtendedTrustManager =
    val store =
      if authorities.isEmpty then
        null
      else
        val s = KeyStore.getInstance(KeyStore.getDefaultType)
        s.load(null, null)
        authorities.zipWithIndex.foreach((c, i) => s.setCertificateEntry(s"ca-${i}", c))
        s
    val f = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm)
    f.init(store)
    f.getTrustManagers
      .collectFirst { case t: X509ExtendedTrustManager =>
        t
      }
      .getOrElse(throw invalid("This JVM can't check host names of certificates"))

end ClusterTls
