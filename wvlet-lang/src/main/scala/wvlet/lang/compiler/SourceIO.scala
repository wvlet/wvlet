package wvlet.lang.compiler

import wvlet.uni.io.IO
import wvlet.uni.log.LogSupport

/**
  * Cross-platform file I/O for the wvlet compiler. All concrete file/system access lives in the
  * platform-specific [[SourceIOCompat]] trait, which on every supported platform (JVM, Node.js,
  * Native) delegates to `wvlet.uni.io.IO`. Browser embedding is not a supported target —
  * `wvlet-lang.js` is built with `ModuleKind.CommonJSModule` so uni's Node module imports (`os` /
  * `fs` / `path` / `zlib`) resolve correctly.
  */
object SourceIO extends SourceIOCompat with LogSupport:
  val ignoredFolders: Set[String] = Set("spec", "target")

  /** The folder that is searched for models even when its parent has no source file */
  val modelsFolder: String = "models"

  /** Whether `folder` directly holds a `.wv` file */
  private[compiler] def holdsWvletFile(folder: String): Boolean =
    isDirectory(folder) && listFiles(folder).exists(_.endsWith(".wv"))

  /** Whether a folder inside a project belongs to a tool: hidden ones and `node_modules` */
  private[compiler] def isToolFolder(name: String): Boolean =
    name.startsWith(".") || name == "node_modules"

  private val windowsDrivePath = "[A-Za-z]:[\\\\/].*".r

  /**
    * True for absolute local paths: `/...`, `\...`, which [[IO.path]] reads as `/...`, or a Windows
    * drive path such as `C:\...`
    */
  def isAbsolutePath(path: String): Boolean =
    path.startsWith("/") || path.startsWith("\\") || windowsDrivePath.matches(path)

  /** The absolute, normalized form of a local path, resolved against the current directory */
  def absolutePath(path: String): String =
    val p   = IO.path(path)
    val abs =
      if p.isAbsolute then
        p
      else
        IO.currentDirectory.resolve(p)
    abs.normalize.path

  def listSourceFiles(path: String): Seq[VirtualFile] = listSourceFiles(LocalFile(path))

  def listSourceFiles(path: VirtualFile, level: Int = 0): Seq[VirtualFile] =
    val lst = Seq.newBuilder[VirtualFile]
    if path.isDirectory && !ignoredFolders.contains(path.name) then
      val filesInDir       = path.listFiles
      val hasAnySourceFile = filesInDir.exists(_.isSourceFile)
      // Improve scan performance by descending only into directories that contain a source file
      if hasAnySourceFile then
        for f <- filesInDir do
          lst ++= listSourceFiles(f, level + 1)
    else if path.isSourceFile then
      lst += path
    lst.result()

  /**
    * List all source files under the path, descending into every subfolder except ignored ones,
    * those of tools, and nested projects. Used for well-known folders like `catalog/` (#1881) whose
    * nested layout (`catalog/<name>/<schema>.wv`) has no source files at the intermediate levels,
    * so the source-file-gated scan of [[listSourceFiles]] would skip them
    */
  def listSourceFilesRecursively(path: String): Seq[VirtualFile] = listSourceFilesRecursively(
    LocalFile(path),
    level = 0
  )

  // Bounds the traversal depth as a symlink-cycle guard
  private[compiler] val maxScanDepth = 32

  private def listSourceFilesRecursively(path: VirtualFile, level: Int): Seq[VirtualFile] =
    val lst = Seq.newBuilder[VirtualFile]
    if level >= maxScanDepth then
      warn(s"Skipping ${path.path}: folder nesting exceeds ${maxScanDepth} levels")
    else if path.isDirectory && !ignoredFolders.contains(path.name) &&
      !(level > 0 && isToolFolder(path.name))
    then
      val children = path.listFiles
      // A nested project has its own models
      if level == 0 || !children.exists(_.name == WvletProject.ManifestFileName) then
        for f <- children do
          lst ++= listSourceFilesRecursively(f, level + 1)
    else if path.isSourceFile then
      lst += path
    lst.result()

end SourceIO
