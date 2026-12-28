package wvlet.lang.runner

import wvlet.lang.compiler.WvletHome
import java.io.File
import java.net.URLClassLoader
import java.nio.file.Files
import java.nio.file.Path

/** A process that runs the stage task of its standard input in the folder `args(0)` */
object FlowStageProcess:

  /** Where a process ends as if killed. The names are the second argument of [[main]] */
  enum Death:
    case BeforeRun

    /** Once its changes are staged, before or while they commit */
    case Staged

    /** Once the commit is in the log, maybe before the process knows */
    case InLog

    /** Once it knows, before it answers */
    case BeforeAnswer

  // sbt loads test classes through a URLClassLoader, so java.class.path alone misses them
  private def testClassPath: String =
    val urls =
      Iterator
        .iterate(getClass.getClassLoader)(_.getParent)
        .takeWhile(_ != null)
        .collect { case u: URLClassLoader =>
          u.getURLs.toSeq.map(url => Path.of(url.toURI).toString)
        }
        .flatten
    (urls.toSeq :+ sys.props("java.class.path")).mkString(File.pathSeparator)

  /** Start a process that prints `ready`, and then the outcome of its task */
  def start(dir: Path, log: File, death: Option[(Death, Path)] = None): Process =
    val pb = ProcessBuilder(
      (
        Seq(
          Path.of(sys.props("java.home"), "bin", "java").toString,
          "-Xmx512m",
          "--add-modules",
          "jdk.incubator.vector",
          s"-Duser.home=${dir}",
          "-cp",
          testClassPath,
          "wvlet.lang.runner.FlowStageProcess",
          dir.resolve("work").toString
        ) ++ death.toSeq.flatMap((d, database) => Seq(d.toString, database.toString))
      )*
    ).directory(dir.toFile).redirectError(log)
    pb.environment().remove(WvletHome.EnvName)
    pb.start()

  private def count(folder: Path): Int = Option(folder.toFile.list()).fold(0)(_.length)

  // Ends this process once `folder` has more files than now
  private def dieAtNextFileOf(folder: Path): Unit =
    val before = count(folder)
    val t      = Thread(() =>
      while count(folder) <= before do
        Thread.onSpinWait()
      Runtime.getRuntime.halt(9)
    )
    t.setDaemon(true)
    t.start()

  def main(args: Array[String]): Unit =
    println("ready")
    val task  = FlowStageTask.fromJson(String(System.in.readAllBytes(), "UTF-8"))
    val death = args.lift(1).map(Death.valueOf)
    death.foreach {
      case Death.BeforeRun =>
        Runtime.getRuntime.halt(9)
      case Death.Staged =>
        dieAtNextFileOf(Path.of(args(2), "staging"))
      case Death.InLog =>
        dieAtNextFileOf(Path.of(args(2), "log"))
      case Death.BeforeAnswer =>
    }
    val outcome = FlowStageTask.run(task, args.head)
    if death.isDefined then
      Runtime.getRuntime.halt(9)
    println(outcome.toJson)

end FlowStageProcess
