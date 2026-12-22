package wvlet.lang.runner

import org.sqlite.SQLiteErrorCode
import org.sqlite.SQLiteException

import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.Statement
import java.util.Properties
import scala.util.Using
import scala.util.control.NonFatal

/** Opens SQLite databases that several processes share */
object SQLiteDatabase:
  private val OpenTimeoutMillis = 10000L

  /**
    * Opens the database at `dbPath` in WAL mode, creating it and its folder when missing, and runs
    * `setup`, which creates or migrates its tables, in a write transaction. Connections that open
    * or close the database at the same time can make the switch to WAL fail without waiting for the
    * busy timeout, so the open is tried again for a while.
    */
  def open(dbPath: Path)(setup: Statement => Unit): Connection =
    Option(dbPath.getParent).foreach(Files.createDirectories(_))
    val deadline = System.nanoTime() + OpenTimeoutMillis * 1000000L
    var result   = Option.empty[Connection]
    while result.isEmpty do
      try
        result = Some(tryOpen(dbPath, setup))
      catch
        case e: SQLiteException if isContention(e) && System.nanoTime() < deadline =>
          Thread.sleep(5L + scala.util.Random.nextInt(20))
    result.get

  private def tryOpen(dbPath: Path, setup: Statement => Unit): Connection =
    // Connect through the driver itself: DriverManager only returns drivers visible to the caller's
    // class loader, which fails when the driver was registered by another loader (e.g. a server
    // embedded in a test JVM)
    val conn = org.sqlite.JDBC().connect(s"jdbc:sqlite:${dbPath}", Properties())
    try
      Using.resource(conn.createStatement()) { stmt =>
        stmt.execute("pragma busy_timeout = 10000")
        stmt.execute("pragma journal_mode = WAL")
        stmt.execute("begin immediate")
        setup(stmt)
        stmt.execute("commit")
      }
      conn
    catch
      case NonFatal(e) =>
        conn.close()
        throw e

  private def isContention(e: SQLiteException): Boolean =
    // The low byte of an extended result code is its primary code
    val primary = e.getResultCode.code & 0xff
    primary == SQLiteErrorCode.SQLITE_BUSY.code ||
    e.getResultCode == SQLiteErrorCode.SQLITE_IOERR_DELETE_NOENT

end SQLiteDatabase
