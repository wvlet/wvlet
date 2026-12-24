# Keep the listing of source folders between compiles

## Problem
Every compile lists the source folders again, sorts the files, and reads each file's time. In a project of 1,000 files that is most of the compile of a small query.

## Approach
- `SourceFolders` keeps the entries of each folder while the folder's modified time stands. Adding, removing, or renaming an entry changes that time. A folder changed less than 10 seconds before it was listed is listed again, for file systems with coarse times.
- `CompilationUnitCache` returns the same sorted units while no folder changed. When a file is gone, its unit is released, so that its models no longer resolve.
- Edits are still found by reading each file's time. A unit is compiled again when the time is another one than when its text was read, not only a later one: a file moved over another keeps its older time.

## Platforms
The JVM reads a folder's time through a link. uni's `info` reads the link's own time, so on Scala.js and Scala Native a source folder that is a link is listed each time, as before.

## Not done
Reading the times of 1,000 files costs 0.75 ms on Linux and about 2 ms on a Mac. Avoiding it needs a file watcher.
