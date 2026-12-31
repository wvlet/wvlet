package wvlet.lang.server

import wvlet.lang.api.v1.frontend.FileApi
import wvlet.lang.api.v1.io.FileEntry
import wvlet.lang.compiler.WorkEnv
import wvlet.uni.control.IO
import wvlet.uni.http.ServiceStatus
import wvlet.uni.log.LogSupport

import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import scala.annotation.tailrec
import scala.util.Failure
import scala.util.Success
import scala.util.Try

class FileApiImpl(workEnv: WorkEnv) extends FileApi with LogSupport:

  private def relativePath(path: String): String = path
    .stripPrefix("./")
    .stripPrefix(s"${workEnv.path}/")

  private def toFileEntry(f: java.io.File): FileEntry = FileEntry(
    name = f.getName,
    path = relativePath(f.getPath),
    exists = f.exists(),
    isDirectory = f.isDirectory,
    size = f.length(),
    lastUpdatedAtMillis = f.lastModified()
  )

  /** The file of the path, which must be in the work folder with all links followed */
  private def getFile(path: String): java.io.File =
    val f = java.io.File(workEnv.path, path)
    if !isInWorkFolder(f, workFolder) then
      throw ServiceStatus
        .PERMISSION_DENIED_U14
        .newException(s"The path isn't in the work folder: ${path}")
    f

  private def workFolder: Option[Path] = realPath(Path.of(workEnv.path))

  private def isInWorkFolder(f: java.io.File, folder: Option[Path]): Boolean =
    // No file has a name that isn't a path, such as one with a NUL
    Try(f.toPath)
      .toOption
      .forall(p => realPath(p).exists(real => folder.exists(real.startsWith(_))))

  /**
    * The path with its links followed, where a part that doesn't exist stays as it is. None when it
    * can't be told where the path leads, as for a link to a missing file or a name that is too long
    */
  private def realPath(path: Path): Option[Path] =
    @tailrec
    def loop(p: Path, missing: List[Path]): Option[Path] =
      Try(p.toRealPath()) match
        case Success(real) =>
          Some(missing.foldLeft(real)(_.resolve(_)).normalize())
        case Failure(e) =>
          val parent       = Option(p.getParent).getOrElse(Path.of(""))
          val isBelowAFile = Files.isRegularFile(parent)
          if isBelowAFile || (e.isInstanceOf[NoSuchFileException] && !Files.isSymbolicLink(p)) then
            loop(parent, p.getFileName :: missing)
          else
            None
    loop(path, Nil)

  override def listFiles(request: FileApi.FileRequest): List[FileEntry] =
    val f                          = getFile(request.relativePath)
    val files: Array[java.io.File] =
      if !f.exists() then
        Array.empty
      else
        Option(f.listFiles()).getOrElse(Array.empty)
    val folder  = workFolder
    val entries = files.collect {
      case d if d.isDirectory && !d.getName.startsWith(".") && isInWorkFolder(d, folder) =>
        toFileEntry(d)
      case f if f.getName.endsWith(".wv") && isInWorkFolder(f, folder) =>
        toFileEntry(f)
    }
    entries.sorted.toList

  override def getFile(request: FileApi.FileRequest): FileEntry =
    val f = getFile(request.relativePath)
    toFileEntry(f)

  override def getPath(request: FileApi.FileRequest): List[FileEntry] =
    if request.relativePath.isEmpty || request.relativePath == "." then
      List.empty
    else
      val paths: Array[String] = request.relativePath.split("/")
      (1 to paths.size)
        .map { i =>
          val p = paths.take(i).mkString("/")
          val f = getFile(p)
          toFileEntry(f)
        }
        .toList

  override def readFile(request: FileApi.FileRequest): FileEntry =
    val f = getFile(request.relativePath)
    toFileEntry(f).copy(content =
      if !f.exists() then
        None
      else
        Some(IO.readAsString(f))
    )

  override def saveFile(request: FileApi.SaveFileRequest): Unit =
    throw ServiceStatus.UNIMPLEMENTED_U8.newException("The server doesn't save files")

end FileApiImpl
