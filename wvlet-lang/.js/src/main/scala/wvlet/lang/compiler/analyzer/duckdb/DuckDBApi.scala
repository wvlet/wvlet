package wvlet.lang.compiler.analyzer.duckdb

import wvlet.lang.compiler.QueryCancel

import scala.scalajs.js
import scala.scalajs.js.annotation.*
import scala.util.Try

/**
  * Scala.js bindings to libduckdb's C API via [[Koffi]]. Mirrors the Scala Native bindings in
  * `.native/.../DuckDBApi.scala` — same 9 functions, same type enum.
  *
  * Library lookup is lazy: the first `instance` call probes a few well-known paths plus the
  * `WVLET_LIBDUCKDB` env var. If none resolve, `instance` returns `None` and the JS DuckDB backend
  * reports `isAvailable = false`. JSON files keep working because `DuckDBAnalyzer` routes them
  * through `JSONAnalyzer` higher up.
  */
private[duckdb] class DuckDBApi private (libPath: String):

  private val lib: KoffiLib = Koffi.module.load(libPath)

  // Declare the duckdb_result struct layout so koffi can size stack allocations correctly
  // when functions take `_Out_ duckdb_result *`. Fields below `internal_data` are all
  // deprecated per duckdb.h, but their slots still have to be present.
  Koffi
    .module
    .struct(
      "duckdb_result",
      js.Dynamic
        .literal(
          deprecated_column_count = "uint64_t",
          deprecated_row_count = "uint64_t",
          deprecated_rows_changed = "uint64_t",
          deprecated_columns = "void *",
          deprecated_error_message = "char *",
          internal_data = "void *"
        )
    )

  // Bound functions. Stored as `js.Function` and invoked via `.call(thisArg, args*)`; output
  // pointers are passed as single-element `js.Array` instances per koffi convention.
  val duckdb_open: js.Function = lib.func(
    "int duckdb_open(const char *path, _Out_ void **out_database)"
  )

  val duckdb_close: js.Function   = lib.func("void duckdb_close(_Inout_ void **database)")
  val duckdb_connect: js.Function = lib.func(
    "int duckdb_connect(void *database, _Out_ void **out_connection)"
  )

  val duckdb_disconnect: js.Function = lib.func("void duckdb_disconnect(_Inout_ void **connection)")
  val duckdb_query: js.Function      = lib.func(
    "int duckdb_query(void *connection, const char *query, _Out_ duckdb_result *out_result)"
  )

  val duckdb_destroy_result: js.Function = lib.func(
    "void duckdb_destroy_result(_Inout_ duckdb_result *result)"
  )

  val duckdb_result_error: js.Function = lib.func(
    "const char *duckdb_result_error(duckdb_result *result)"
  )

  val duckdb_column_count: js.Function = lib.func(
    "uint64_t duckdb_column_count(duckdb_result *result)"
  )

  val duckdb_column_name: js.Function = lib.func(
    "const char *duckdb_column_name(duckdb_result *result, uint64_t col)"
  )

  val duckdb_column_type: js.Function = lib.func(
    "int duckdb_column_type(duckdb_result *result, uint64_t col)"
  )

  // Chunk / vector API for row iteration. The deprecated `duckdb_value_*` row API was
  // neutered in DuckDB 1.5.2 (returns null/0), so the chunk API is the only working path.
  // `duckdb_fetch_chunk` takes `duckdb_result` BY VALUE — koffi marshals our js.Object as the
  // 48-byte struct automatically.
  val duckdb_fetch_chunk: js.Function = lib.func("void *duckdb_fetch_chunk(duckdb_result result)")

  val duckdb_destroy_data_chunk: js.Function = lib.func(
    "void duckdb_destroy_data_chunk(_Inout_ void **chunk)"
  )

  val duckdb_data_chunk_get_size: js.Function = lib.func(
    "uint64_t duckdb_data_chunk_get_size(void *chunk)"
  )

  val duckdb_data_chunk_get_vector: js.Function = lib.func(
    "void *duckdb_data_chunk_get_vector(void *chunk, uint64_t col)"
  )

  val duckdb_vector_get_data: js.Function = lib.func("void *duckdb_vector_get_data(void *vector)")

  val duckdb_vector_get_validity: js.Function = lib.func(
    "uint64_t *duckdb_vector_get_validity(void *vector)"
  )

  val duckdb_validity_row_is_valid: js.Function = lib.func(
    "bool duckdb_validity_row_is_valid(uint64_t *validity, uint64_t row)"
  )

end DuckDBApi

private[duckdb] object DuckDBApi:

  /** Cached load attempt — populated lazily on first access. */
  private lazy val cached: Option[DuckDBApi] =
    if isNode && koffiError.isEmpty then
      tryLoad()
    else
      None

  /** Why koffi, the npm package that calls libduckdb, could not be loaded */
  private lazy val koffiError: Option[String] = Try(Koffi.module)
    .failed
    .toOption
    .map(_.getMessage.linesIterator.nextOption().getOrElse("unknown error"))

  // A browser loads no native library, and has no `process`
  private def isNode: Boolean = js.typeOf(js.Dynamic.global.process) != "undefined"

  /** Real [[DuckDBApi]] if libduckdb is loadable on this Node runtime, otherwise `None`. */
  def instance: Option[DuckDBApi] = cached

  /** Error message for when koffi or libduckdb could not be loaded */
  def notAvailableMessage: String =
    if !isNode then
      "DuckDB is not available: it needs Node.js"
    else
      koffiError match
        case Some(reason) =>
          "DuckDB is not available: the npm package koffi, which loads libduckdb, could not be " +
            s"loaded (${reason}). Run `npm install koffi`, or reinstall @wvlet/cli"
        case None =>
          libduckdbNotAvailable

  private def libduckdbNotAvailable: String =
    "libduckdb is not available. Install DuckDB (e.g. `brew install duckdb`) or set " +
      "WVLET_LIBDUCKDB to the absolute path of libduckdb: " +
      "https://wvlet.org/wvlet/docs/usage/install#npm"

  private def tryLoad(): Option[DuckDBApi] = candidatePaths
    .iterator
    .flatMap { p =>
      Try(new DuckDBApi(p))
        .toOption
        .map { api =>
          QueryCancel.setDuckDBLibraryPath(p)
          api
        }
    }
    .nextOption()

  /**
    * Resolution order:
    *   1. `WVLET_LIBDUCKDB` env var (explicit override)
    *   2. Well-known absolute paths for the current platform/arch
    *   3. Bare `libduckdb` so the OS loader falls back to its own search path
    */
  private def candidatePaths: List[String] =
    val process     = js.Dynamic.global.process
    val envPaths    = envVar("WVLET_LIBDUCKDB").toList
    val platform    = process.platform.toString
    val arch        = process.arch.toString
    val systemPaths =
      platform match
        case "darwin" =>
          arch match
            case "arm64" =>
              List("/opt/homebrew/lib/libduckdb.dylib", "/usr/local/lib/libduckdb.dylib")
            case _ =>
              List("/usr/local/lib/libduckdb.dylib", "/opt/homebrew/lib/libduckdb.dylib")
        case "linux" =>
          List(
            "/usr/local/lib/libduckdb.so",
            "/usr/lib/libduckdb.so",
            "/usr/lib/x86_64-linux-gnu/libduckdb.so",
            "/usr/lib/aarch64-linux-gnu/libduckdb.so"
          )
        case "win32" =>
          List("C:\\Program Files\\duckdb\\duckdb.dll")
        case _ =>
          Nil
    val bareName =
      if platform == "win32" then
        "duckdb.dll"
      else
        "libduckdb"
    envPaths ++ systemPaths ++ List(bareName)

  end candidatePaths

  /** A non-empty environment variable value. */
  private def envVar(name: String): Option[String] =
    val v = js.Dynamic.global.process.env.selectDynamic(name)
    if js.isUndefined(v) || v == null then
      None
    else
      Some(v.toString).filter(_.nonEmpty)

end DuckDBApi

/**
  * Mirror of `enum DUCKDB_TYPE` from `duckdb.h`. Only the codes we map to wvlet types are named;
  * everything else falls through to `DataType.AnyType` in `DuckDBCompat`. Identical to the Native
  * binding.
  */
private[duckdb] object DuckDBType:
  inline val INVALID   = 0
  inline val BOOLEAN   = 1
  inline val TINYINT   = 2
  inline val SMALLINT  = 3
  inline val INTEGER   = 4
  inline val BIGINT    = 5
  inline val UTINYINT  = 6
  inline val USMALLINT = 7
  inline val UINTEGER  = 8
  inline val UBIGINT   = 9
  inline val FLOAT     = 10
  inline val DOUBLE    = 11
  inline val TIMESTAMP = 12
  inline val DATE      = 13
  inline val TIME      = 14
  inline val INTERVAL  = 15
  inline val HUGEINT   = 16
  inline val VARCHAR   = 17
  inline val BLOB      = 18
  inline val DECIMAL   = 19
end DuckDBType
