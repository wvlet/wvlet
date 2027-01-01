package wvlet.lang.engine

import wvlet.lang.compiler.*
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.model.plan.Relation
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path

/** Queries on files of an in-process server, which is also the S3 endpoint */
trait RemoteFilesSuite extends UniTest with QueryPlans with FailureCodes:
  /** A folder for local files. It is deleted after the tests */
  protected val dir: Path = Files.createTempDirectory("wvlet-remote-files")

  protected val server: RangeServer = RangeServer()

  protected val s3: S3Settings = S3Settings
    .default
    .withEndpoint(server.url)
    .withRegion("us-east-1")
    .withPathStyle(true)
    .withAnonymous(true)

  override protected lazy val compiler: Compiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(dir.toString))
  )

  protected def newEngine: WvletEngine = WvletEngine(baseDir = dir.toString, s3 = s3)

  override protected def afterAll: Unit =
    server.close()
    FileSystem.deleteRecursively(IOPath.parse(dir.toString))

  /** Runs `f` with a compiled query. An error of the compilation is thrown */
  protected def compiled[A](q: String)(f: Context ?=> Relation => A): A =
    val unit           = CompilationUnit.fromWvletString(q)
    val r              = compiler.compileSingleUnit(unit)
    given ctx: Context = r.context
    f(
      EngineTPCHBench
        .queryOf(unit)
        .getOrElse(throw r.failureReport.values.headOption.getOrElse(Exception("No query")))
    )

  /** The rows of a query */
  protected def run(q: String, engine: WvletEngine = newEngine): Seq[Seq[Any]] =
    compiled(q)(engine.execute(_).rows.map(_.toSeq).toSeq)

  /** Runs `body` while only URLs with these prefixes may be read */
  protected def withPolicy[A](prefixes: String*)(body: => A): A =
    withPolicy(RemoteAccessPolicy.allowPrefixes(prefixes))(body)

  protected def withPolicy[A](policy: RemoteAccessPolicy)(body: => A): A =
    val prev = RemoteAccess.policy
    RemoteAccess.setProcessPolicy(policy)
    try body
    finally RemoteAccess.setProcessPolicy(prev)

end RemoteFilesSuite
