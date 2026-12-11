import sbt.*
import sbt.util.Logger

import java.io.ByteArrayOutputStream
import java.io.FileOutputStream
import java.nio.file.Files
import java.util.jar.Attributes
import java.util.jar.JarEntry
import java.util.jar.JarFile
import java.util.jar.JarOutputStream
import java.util.jar.Manifest
import scala.collection.mutable
import scala.jdk.CollectionConverters.*

/**
  * One jar holding a project and its runtime dependencies, e.g. the JDBC driver for tools that take
  * a single driver jar. The first copy of a class wins, `META-INF/services` files are merged, and
  * signatures and module descriptors are dropped.
  */
object AllInOneJar:
  private def dropped(name: String): Boolean =
    val upper = name.toUpperCase
    upper == "META-INF/MANIFEST.MF" || upper.endsWith("MODULE-INFO.CLASS") || (
      upper.startsWith("META-INF/") && !upper.drop(9).contains('/') && (
        upper.endsWith(".SF") || upper.endsWith(".DSA") || upper.endsWith(".RSA") ||
          upper.endsWith(".EC")
      )
    )

  def write(classpath: Seq[File], out: File, log: Logger): File =
    val entries  = mutable.LinkedHashMap.empty[String, Array[Byte]]
    val services = mutable.LinkedHashMap.empty[String, mutable.LinkedHashSet[String]]
    def add(name: String, bytes: => Array[Byte]): Unit =
      if name.startsWith("META-INF/services/") && !name.endsWith("/") then
        val lines = String(bytes, "UTF-8")
          .linesIterator
          .map(_.trim)
          .filter(l => l.nonEmpty && !l.startsWith("#"))
        services.getOrElseUpdate(name, mutable.LinkedHashSet.empty) ++= lines
      else if !name.endsWith("/") && !dropped(name) && !entries.contains(name) then
        entries(name) = bytes
    classpath.foreach { f =>
      if f.isDirectory then
        (f ** "*")
          .get()
          .filter(_.isFile)
          .foreach { c =>
            add(IO.relativize(f, c).get.replace('\\', '/'), IO.readBytes(c))
          }
      else if f.isFile && f.getName.endsWith(".jar") then
        val jar = JarFile(f)
        try jar
            .entries()
            .asScala
            .foreach { e =>
              add(e.getName, jar.getInputStream(e).readAllBytes())
            }
        finally jar.close()
    }
    val manifest = Manifest()
    manifest.getMainAttributes.put(Attributes.Name.MANIFEST_VERSION, "1.0")
    if entries.keys.exists(_.startsWith("META-INF/versions/")) then
      manifest.getMainAttributes.put(Attributes.Name.MULTI_RELEASE, "true")
    IO.createDirectory(out.getParentFile)
    val os = JarOutputStream(FileOutputStream(out), manifest)
    try
      entries.foreach { (name, bytes) =>
        os.putNextEntry(JarEntry(name))
        os.write(bytes)
        os.closeEntry()
      }
      services.foreach { (name, lines) =>
        os.putNextEntry(JarEntry(name))
        os.write(lines.mkString("", "\n", "\n").getBytes("UTF-8"))
        os.closeEntry()
      }
    finally
      os.close()
    log.info(s"Wrote ${out} (${out.length / 1024 / 1024} MB, ${entries.size} entries)")
    out

  end write

end AllInOneJar
