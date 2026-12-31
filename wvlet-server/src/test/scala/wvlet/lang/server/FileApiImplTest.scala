package wvlet.lang.server

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.frontend.FileApi
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.test.WvletDITest
import wvlet.uni.http.ServiceException
import wvlet.uni.http.ServiceStatus
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

import java.nio.file.Files
import java.nio.file.Path

class FileApiImplTest extends WvletDITest:

  initDesign:
    _.bindImpl[FileApi, FileApiImpl].bindInstance[WorkEnv](WorkEnv("spec/basic"))

  test("list files") {
    val api = dep[FileApi]
    val lst = api.listFiles(FileApi.FileRequest(""))
    lst shouldNotBe empty
    lst.filter(_.isFile).forall(_.name.endsWith(".wv")) shouldBe true

    lst.filter(_.isDirectory) shouldNotBe empty
  }

  test("get empty path") {
    val api = dep[FileApi]
    val lst = api.getPath(FileApi.FileRequest(""))
    lst shouldBe empty
  }

  test("get single path") {
    val api = dep[FileApi]
    val lst = api.getPath(FileApi.FileRequest("update"))
    lst shouldNotBe empty
    lst.size shouldBe 1
    lst.head.path shouldBe "update"
  }

  test("get multiple paths") {
    val api = dep[FileApi]
    val lst = api.getPath(FileApi.FileRequest("update/append.wv"))
    lst shouldNotBe empty
    lst.size shouldBe 2
    lst.map(_.path) shouldBe Seq("update", "update/append.wv")
    lst.head.isFile shouldBe false
    lst.last.isFile shouldBe true
  }

  test("reject invalid path") {
    val api = dep[FileApi]
    val ex  = intercept[WvletLangException] {
      api.listFiles(FileApi.FileRequest("../"))
    }
    ex.statusCode.isUserError shouldBe true
  }

  // <temp>/work with a query and a folder, and next to it a file and a folder that it must not show
  private def withWorkFolder(body: Path => Unit): Unit =
    val temp = Files.createTempDirectory("file-api")
    try
      val work = Files.createDirectories(temp.resolve("work"))
      Files.createDirectories(work.resolve("sub"))
      Files.writeString(work.resolve("a.wv"), "select 1")
      Files.writeString(work.resolve("sub/b.wv"), "select 2")
      Files.writeString(temp.resolve("outside.wv"), "select 'outside'")
      Files.createDirectories(temp.resolve("work-2"))
      Files.writeString(temp.resolve("work-2/c.wv"), "select 'sibling'")
      body(work)
    finally
      FileSystem.deleteRecursively(IOPath.parse(temp.toString))

  private def apiOf(work: Path): FileApi = FileApiImpl(WorkEnv(work.toString))

  private def calls(api: FileApi): List[(String, FileApi.FileRequest => Any)] = List(
    "listFiles" -> api.listFiles,
    "getFile"   -> api.getFile,
    "getPath"   -> api.getPath,
    "readFile"  -> api.readFile
  )

  private def refuses(api: FileApi, path: String): Unit =
    for (name, call) <- calls(api) do
      val status =
        try
          s"answered ${call(FileApi.FileRequest(path))}"
        catch
          case e: ServiceException =>
            e.status
      (name, path, status) shouldBe (name, path, ServiceStatus.PERMISSION_DENIED_U14)

  test("refuse paths that leave the work folder") {
    withWorkFolder { work =>
      val api = apiOf(work)
      List(
        "./..",
        "./../outside.wv",
        "./../missing.wv",
        "sub//../../outside.wv",
        "./../work-2",
        "./../work-2/c.wv",
        s"././../../${work.getParent.getFileName}/outside.wv"
      ).foreach(refuses(api, _))
      // The request itself refuses these
      List("..", "../outside.wv", "sub/../../outside.wv").foreach { path =>
        intercept[WvletLangException](FileApi.FileRequest(path)).statusCode shouldBe
          StatusCode.INVALID_ARGUMENT
      }
    }
  }

  test("read an absolute path as one below the work folder") {
    withWorkFolder { work =>
      val api     = apiOf(work)
      val outside = work.getParent.resolve("outside.wv").toString
      api.readFile(FileApi.FileRequest(outside)).content shouldBe None
      api.getFile(FileApi.FileRequest(outside)).exists shouldBe false
      api.listFiles(FileApi.FileRequest(work.getParent.toString)) shouldBe Nil
      api.readFile(FileApi.FileRequest("/a.wv")).content shouldBe Some("select 1")
    }
  }

  test("refuse links that leave the work folder, and leave them out of lists") {
    withWorkFolder { work =>
      val temp = work.getParent
      Files.createSymbolicLink(work.resolve("link.wv"), temp.resolve("outside.wv"))
      Files.createSymbolicLink(work.resolve("up"), temp)
      Files.createSymbolicLink(work.resolve("sibling"), Path.of("../work-2"))
      Files.createSymbolicLink(work.resolve("again"), work.resolve("up"))
      Files.createSymbolicLink(work.resolve("gone.wv"), Path.of("../not-there.wv"))
      Files.createSymbolicLink(work.resolve("loop.wv"), Path.of("loop.wv"))
      val api = apiOf(work)
      List(
        "link.wv",
        "up",
        "up/outside.wv",
        "up/missing.wv",
        "sibling",
        "sibling/c.wv",
        "again/outside.wv",
        "gone.wv",
        "loop.wv"
      ).foreach(refuses(api, _))
      api.listFiles(FileApi.FileRequest("")).map(_.name) shouldBe List("sub", "a.wv")
    }
  }

  // As with the default work folder `.`, whose files are opened by a shorter path than the absolute one
  test("refuse links that leave a relative work folder, also in a long path") {
    withWorkFolder { work =>
      Files.createSymbolicLink(work.resolve("link.wv"), work.getParent.resolve("outside.wv"))
      val folder = Path.of("").toAbsolutePath.relativize(work.toRealPath())
      val api    = apiOf(folder)
      api.readFile(FileApi.FileRequest("a.wv")).content shouldBe Some("select 1")
      api.readFile(FileApi.FileRequest("missing.wv")).content shouldBe None
      refuses(api, "link.wv")
      // The limit of a path is 1,024 bytes on macOS and 4,096 on Linux
      for length <- (900 to 1100 by 2) ++ (3900 to 4200 by 2) do
        val path    = "./" * ((length - folder.toString.length) / 2) + "link.wv"
        val content =
          try
            api.readFile(FileApi.FileRequest(path)).content
          catch
            case e: ServiceException =>
              None
        (length, content) shouldBe (length, None)
    }
  }

  test("answer for paths inside the work folder, also through links") {
    withWorkFolder { work =>
      Files.createSymbolicLink(work.resolve("inner"), work.resolve("sub"))
      Files.createSymbolicLink(work.resolve("inner.wv"), Path.of("sub/b.wv"))
      Files.createDirectories(work.resolve("..data"))
      Files.writeString(work.resolve("..data/d.wv"), "select 4")
      val link = Files.createSymbolicLink(work.getParent.resolve("link-to-work"), work)
      for folder <- List(work, link, Path.of(s"${work}/sub/..")) do
        val api             = apiOf(folder)
        def read(p: String) = api.readFile(FileApi.FileRequest(p)).content
        def list(p: String) = api.listFiles(FileApi.FileRequest(p)).map(_.path)
        read("a.wv") shouldBe Some("select 1")
        read("./sub/../a.wv") shouldBe Some("select 1")
        read("sub/b.wv") shouldBe Some("select 2")
        read("inner/b.wv") shouldBe Some("select 2")
        read("inner.wv") shouldBe Some("select 2")
        read("..data/d.wv") shouldBe Some("select 4")
        list("") shouldBe List("inner", "sub", "a.wv", "inner.wv")
        list("sub") shouldBe List("sub/b.wv")
        list("inner") shouldBe List("inner/b.wv")
        api.getPath(FileApi.FileRequest("sub/b.wv")).map(_.path) shouldBe List("sub", "sub/b.wv")
        // Missing files, also below a file and with a name that no file has
        for p <- List("missing.wv", "missing/x.wv", "a.wv/x", "x\u0000.wv") do
          read(p) shouldBe None
          list(p) shouldBe Nil
          api.getFile(FileApi.FileRequest(p)).exists shouldBe false
    }
  }

end FileApiImplTest
