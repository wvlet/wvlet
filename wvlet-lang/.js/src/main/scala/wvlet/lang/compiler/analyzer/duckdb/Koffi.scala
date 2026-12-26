package wvlet.lang.compiler.analyzer.duckdb

import scala.scalajs.LinkingInfo
import scala.scalajs.LinkingInfo.ModuleKind
import scala.scalajs.js

/**
  * Minimal Scala.js facade for the [koffi](https://www.npmjs.com/package/koffi) FFI library.
  *
  * koffi ships prebuilt N-API addons for every major platform (darwin arm64/x64, linux
  * x64/arm64/musl, windows x64/arm64, freebsd, openbsd), so installing it via npm needs no build
  * toolchain. We use it to call `libduckdb`'s C API synchronously from Node — same 9-function
  * surface the Scala Native backend loads at runtime via `wvlet_duckdb_loader.c`.
  *
  * Only the bits we actually use are surfaced here; the full koffi API is much larger.
  */
@js.native
private[duckdb] trait Koffi extends js.Object:

  /**
    * Load a dynamic library by absolute or system-resolvable path. Throws synchronously on failure
    * (missing file, wrong arch, …).
    */
  def load(path: String): KoffiLib = js.native

  /**
    * Declare a C struct layout so it can be used in function signatures. The returned type handle
    * isn't called directly — koffi looks it up by the struct name when it parses the cdecl strings
    * passed to `KoffiLib.func`.
    */
  def struct(name: String, fields: js.Object): js.Any = js.native

  /**
    * Read a typed value at a byte offset within a raw pointer, including an inner pointer as
    * `void *`, so that it stays a koffi pointer rather than getting auto-stringified to JS
    */
  def decode(value: js.Any, offset: Int, `type`: js.Any): js.Any = js.native
  def decode(value: js.Any, `type`: js.Any): js.Any              = js.native
  def array(elementType: String, count: Int): js.Any             = js.native
  def address(ptr: js.Any): js.BigInt                            = js.native

end Koffi

private[duckdb] object Koffi:
  /**
    * koffi, loaded on first use. Don't import it with `@JSImport`: that puts a static import into
    * every bundle, so that the SDK fails to load without koffi, also when DuckDB is never used.
    */
  lazy val module: Koffi = require("koffi").asInstanceOf[Koffi]

  private def require: js.Dynamic =
    LinkingInfo.linkTimeIf(LinkingInfo.moduleKind == ModuleKind.ESModule) {
      js.Dynamic.global.process.getBuiltinModule("node:module").createRequire(js.`import`.meta.url)
    } {
      js.Dynamic.global.require
    }

end Koffi

@js.native
private[duckdb] trait KoffiLib extends js.Object:
  /**
    * Bind a C function from this library by its cdecl signature. Returns a callable that runs the C
    * call synchronously. Output-pointer parameters use Windows-SAL-style markers (`_Out_`,
    * `_Inout_`); koffi maps them to single-element JS arrays at the call site.
    */
  def func(signature: String): js.Function = js.native

end KoffiLib
