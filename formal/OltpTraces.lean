/-
Licensed under the Apache License, Version 2.0.

Write the OLTP conformance fixture: `lake exe oltp-traces [output path]`.
-/
import WvletFormal

def defaultOutput : System.FilePath :=
  "../wvlet-oltp/.jvm/src/test/resources/wvlet/lang/oltp/oltp-traces.json"

def main (args : List String) : IO Unit := do
  let path : System.FilePath := (args.head?.map System.FilePath.mk).getD defaultOutput
  if let some dir := path.parent then IO.FS.createDirAll dir
  IO.FS.writeFile path Wvlet.Oltp.Traces.fixture
  IO.println s!"Wrote {path}"
