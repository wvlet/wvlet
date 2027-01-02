package wvlet.lang.compiler

import wvlet.uni.io.IO
import wvlet.uni.io.IOPath

import scala.scalajs.js

/** Node.js only: a browser has no files */
trait SourceIOCompatImpl extends SourceIOCompat:
  override def lastUpdatedAt(path: String): Long =
    val p = IOPath.parse(path)
    if IO.exists(p) then
      val info = IO.info(p)
      val time = info.lastModified.map(_.toEpochMilli).getOrElse(0L)
      // The time of a link is its own. An edit of the linked file is a change too
      if info.isSymbolicLink then
        val fs = js.Dynamic.global.process.getBuiltinModule("fs")
        time max fs.statSync(p.path).mtimeMs.asInstanceOf[Double].toLong
      else
        time
    else
      0L

end SourceIOCompatImpl
