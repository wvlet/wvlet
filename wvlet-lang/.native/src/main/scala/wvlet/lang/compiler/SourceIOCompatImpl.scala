package wvlet.lang.compiler

import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

trait SourceIOCompatImpl extends SourceIOCompat:
  // Not IO.readBytes, which boxes each byte on Native (uni 2026.12.18): 8 times the file's size
  override def readAsBytes(filePath: String): Array[Byte] =
    val in = FileSystem.readStream(IOPath.parse(filePath))
    try in.readAllBytes()
    finally in.close()

  override def readGzipPrefix(filePath: String, bytes: Int): Array[Byte] = Gunzip.prefixOf(
    filePath,
    bytes
  )

end SourceIOCompatImpl
