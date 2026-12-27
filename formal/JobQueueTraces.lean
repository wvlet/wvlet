/-
Licensed under the Apache License, Version 2.0.

Write the job queue conformance fixture: `lake exe job-queue-traces [output path]`.
-/
import WvletFormal

def defaultOutput : System.FilePath :=
  "../wvlet-server/src/test/resources/wvlet/lang/server/job/job-queue-traces.json"

def main (args : List String) : IO Unit := do
  let path : System.FilePath := (args.head?.map System.FilePath.mk).getD defaultOutput
  if let some dir := path.parent then IO.FS.createDirAll dir
  IO.FS.writeFile path Wvlet.JobQueue.Traces.fixture
  IO.println s!"Wrote {path}"
