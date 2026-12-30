package wvlet.lang.compiler

import wvlet.lang.api.StatusCode
import wvlet.uni.io.IO
import wvlet.uni.io.IOPath
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONNull
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.log.LogSupport

/**
  * The catalog and schema a project's models and flow saves write into by default
  */
case class ProjectTarget(catalog: Option[String] = None, schema: Option[String] = None):
  def withCatalog(catalog: String): ProjectTarget = copy(catalog = Some(catalog))
  def noCatalog(): ProjectTarget                  = copy(catalog = None)
  def withSchema(schema: String): ProjectTarget   = copy(schema = Some(schema))
  def noSchema(): ProjectTarget                   = copy(schema = None)

/**
  * The content of a project's `wvlet.json`
  *
  * @param name
  *   The project name, identifying the project on a server
  * @param target
  *   The default catalog and schema of `wvlet build` and flows
  * @param runAs
  *   The principal the project's flows run as on a server (unused locally)
  * @param variables
  *   The variables that queries read as `var.<name>`, with their defaults
  */
case class ProjectManifest(
    name: Option[String] = None,
    target: ProjectTarget = ProjectTarget(),
    runAs: Option[String] = None,
    variables: ProjectVariables = ProjectVariables.empty
):
  def withName(name: String): ProjectManifest                     = copy(name = Some(name))
  def noName(): ProjectManifest                                   = copy(name = None)
  def withTarget(target: ProjectTarget): ProjectManifest          = copy(target = target)
  def withRunAs(runAs: String): ProjectManifest                   = copy(runAs = Some(runAs))
  def noRunAs(): ProjectManifest                                  = copy(runAs = None)
  def withVariables(variables: ProjectVariables): ProjectManifest = copy(variables = variables)

/**
  * A folder of `.wv` files: its root and, when the root holds a `wvlet.json`, its manifest. A
  * folder without `wvlet.json` is an unnamed project.
  *
  * @param root
  *   The work folder: `.` when the project is the current folder, otherwise the absolute path of
  *   the folder holding `wvlet.json`, or the folder `-w` names
  * @param manifest
  *   The parsed `wvlet.json`, if any
  */
case class WvletProject(root: String, manifest: Option[ProjectManifest] = None):
  def name: Option[String]          = manifest.flatMap(_.name)
  def targetCatalog: Option[String] = manifest.flatMap(_.target.catalog)
  def targetSchema: Option[String]  = manifest.flatMap(_.target.schema)

object WvletProject extends LogSupport:
  /** The file name marking a project's root */
  val ManifestFileName: String = "wvlet.json"

  private[lang] val knownKeys: Set[String]       = Set("name", "target", "runAs", "vars")
  private[lang] val knownTargetKeys: Set[String] = Set("catalog", "schema")
  private val namePattern                        = "[A-Za-z_][A-Za-z0-9_]*".r

  /** True for a project name a server accepts: a letter or `_`, then letters, digits, or `_` */
  def isValidName(name: String): Boolean = namePattern.matches(name)

  def manifestPathOf(folder: String): String =
    if folder == "." then
      ManifestFileName
    else
      IO.path(folder, ManifestFileName).path

  /**
    * The project of a work folder. With `.` (the default of `-w`), the root is the nearest folder
    * holding `wvlet.json`, from the current folder upward; without one, the current folder. Any
    * other folder is the root itself, with its `wvlet.json` if present.
    */
  def discover(workFolder: String): WvletProject = discover(workFolder, IO.currentDirectory)

  /** [[discover]] with `currentFolder` standing for the current folder */
  def discover(workFolder: String, currentFolder: IOPath): WvletProject =
    if workFolder == "." then
      val cwd = currentFolder.normalize
      findManifestFolder(cwd) match
        case Some(folder) =>
          val root =
            if folder == cwd then
              "."
            else
              folder.path
          WvletProject(root, Some(readManifest(IO.path(folder.path, ManifestFileName).path)))
        case None =>
          WvletProject(".")
    else
      of(workFolder)

  /** Whether `folder` holds a `wvlet.json` */
  def isRoot(folder: String): Boolean = IO.isFile(manifestPathOf(folder))

  /** The project rooted at `folder`, reading its `wvlet.json` if present, without searching up */
  def of(folder: String): WvletProject =
    val path = manifestPathOf(folder)
    if IO.isFile(path) then
      WvletProject(folder, Some(readManifest(path)))
    else
      WvletProject(folder)

  /** The root of the project that [[discover]] finds, without reading its `wvlet.json` */
  def rootOf(workFolder: String): Option[String] =
    if workFolder == "." then
      findManifestFolder(IO.currentDirectory.normalize).map(_.path)
    else
      Option.when(isRoot(workFolder))(workFolder)

  private def findManifestFolder(start: IOPath): Option[IOPath] = Iterator
    .iterate(Option(start))(_.flatMap(_.parent))
    .takeWhile(_.isDefined)
    .flatten
    .find(dir => IO.isFile(IO.path(dir.path, ManifestFileName).path))

  /** Read and validate a `wvlet.json` (JSONC: comments and trailing commas allowed) */
  def readManifest(path: String): ProjectManifest =
    val text = IO.readString(path)
    parseManifest(text, path)

  /** Parse and validate the text of a `wvlet.json`, naming `path` in errors */
  def parseManifest(text: String, path: String): ProjectManifest =
    def fail(msg: String): Nothing =
      throw StatusCode.INVALID_ARGUMENT.newException(s"Invalid ${path}: ${msg}")

    val json =
      try
        JSON.parse(text)
      catch
        case e: Exception =>
          fail(s"malformed JSON (${e.getMessage})")

    def stringOf(key: String, v: JSONValue): Option[String] =
      v match
        case JSONString(s) =>
          Some(s)
        case _: JSONNull =>
          None
        case _ =>
          fail(s"${key} must be a string")

    json match
      case obj: JSONObject =>
        obj
          .v
          .map(_._1)
          .filterNot(knownKeys.contains)
          .foreach(k => warn(s"Ignoring unknown key '${k}' in ${path}"))
        val name = obj.get("name").flatMap(stringOf("name", _))
        name.foreach { n =>
          if !namePattern.matches(n) then
            fail(
              s"name '${n}' must start with a letter or _ and contain only letters, digits, and _"
            )
        }
        val target =
          obj.get("target") match
            case None | Some(_: JSONNull) =>
              ProjectTarget()
            case Some(t: JSONObject) =>
              t.v
                .map(_._1)
                .filterNot(knownTargetKeys.contains)
                .foreach(k => warn(s"Ignoring unknown key 'target.${k}' in ${path}"))
              ProjectTarget(
                catalog = t.get("catalog").flatMap(stringOf("target.catalog", _)),
                schema = t.get("schema").flatMap(stringOf("target.schema", _))
              )
            case Some(_) =>
              fail("target must be an object with catalog and schema")
        val variables =
          obj.get("vars") match
            case None | Some(_: JSONNull) =>
              Nil
            case Some(vars: JSONObject) =>
              vars
                .v
                .map { (variable, default) =>
                  if !namePattern.matches(variable) then
                    fail(
                      s"variable '${variable}' must start with a letter or _ and contain only letters, digits, and _"
                    )
                  variable ->
                    VariableValue
                      .of(default)
                      .getOrElse(
                        fail(
                          s"the default of vars.${variable} must be a string, a number, or a boolean"
                        )
                      )
                }
                .toList
            case Some(_) =>
              fail("vars must be an object with the default value of each variable")
        ProjectManifest(
          name = name,
          target = target,
          runAs = obj.get("runAs").flatMap(stringOf("runAs", _)),
          variables = ProjectVariables(variables)
        )
      case _ =>
        fail("the manifest must be a JSON object")
    end match

  end parseManifest

end WvletProject
