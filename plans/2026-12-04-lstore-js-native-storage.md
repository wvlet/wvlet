# L-Store local storage on the npm and Native CLIs

## Goals

- `create database`, `save to`, `from`, `call compact()`, and `wvlet catalog compact` work on the npm (Node) and Native CLIs, as they do on the JVM CLI.
- Today every L-Store statement there fails with "Local log storage is not supported on this platform yet", because `LocalLogStorageCompat` throws `NOT_IMPLEMENTED` on JS and Native (the plan's day 1 scope).
- Commits keep the JVM's guarantee (N1): acknowledged only after the log record is durable, and a reader never sees a partial batch.

## Background

- `LogStorage` is the only platform-specific piece. Catalog, codec, `LogWarehouse`, branches, roots, and compaction are shared code; data and partition-set files go through uni's `FileSystem` and Parquet writer, which already run on Node and Native.
- The JVM storage (`JvmLocalLogStorage`) does: write a temp file under `.tmp/` and `fsync` it; put-if-absent by hard-linking it to the name (fails if taken); replace by atomic rename; delete; sorted recursive `list`; `fsync` the folder after each name change (skipped on Windows, which can't open a folder).
- uni's `FileSystem` has no hard link, no `fsync`, and no atomic-replace guarantee, so it can't carry the commit protocol by itself.
- Scala Native 0.5.13's javalib implements exactly the calls the JVM code uses: `Files.createLink` (`link(2)`, `CreateHardLinkW` on Windows), `Files.move(ATOMIC_MOVE)` (`rename(2)`, `MoveFileExW` with replace), `FileChannel.force` (`fsync(2)`, `FlushFileBuffers`), and opening a folder read-only for its `fsync`.
- Scala.js has no `java.nio.file`; uni reaches Node through a private `@JSImport("fs")` facade, which the playground build already tolerates.

## Design

Lane: Standard — it puts the commit protocol (a data storage path) on two new platforms.

- **Native shares the JVM code.** Move `JvmLocalLogStorage` to the JVM+Native shared source folder (renamed `NioLocalLogStorage`), so both platforms run one implementation of the protocol rather than a second hand-written POSIX copy.
- **Shared JVM+Native sources follow uni's layout:** one `jvmNativeSharedSources` setting that adds `<project>/.jvm-native/src/main/scala` and `src/test/scala`, next to `.jvm` / `.js` / `.native`. It replaces the three main-only settings (`lstore`, `engine`, `cli-core`) and their `jvm-native` folders, and gives tests a JVM+Native home.
- **Node gets its own `NodeLocalLogStorage`** with the same steps over `fs`: `openSync(tmp, 'wx')` + `writeSync` + `fsyncSync`; put-if-absent with `linkSync` (`EEXIST` means taken); replace with `renameSync`; `unlinkSync`; recursive `readdirSync` skipping `.tmp/` and dot files; folder `fsync` via `openSync(dir, 'r')`, skipped on `win32`, as on the JVM.
  - Like the JVM, a file another process deletes during a listing is skipped (`ENOENT`), and `read` of a missing path is `None`.
  - It uses a static `@JSImport("fs")` facade, as uni does; `lstore.js` gets `ModuleKind.CommonJSModule` like lang, engine, and runner, so its tests link.
- **Same on-disk layout everywhere**, so a database written by one CLI opens in the others (and the two-process race on a shared folder stays safe across CLIs).
- **Browser:** JS outside Node keeps a clear `NOT_IMPLEMENTED` error naming Node; browser commits stay out of scope.
- **Data files:** no change. Parquet data and partition-set files are written without `fsync` on the JVM too; that gap is the same on every platform and stays out of this PR (noted as a follow-up).
- **Tests:**
  - The basic `LocalLogStorageTest` cases and CRC-on-disk failures move to shared tests, so they run on JVM, JS, and Native; they use uni `FileSystem` for the temp folder and byte flips, and the `.tmp` folder name moves to shared `LocalLogStorage`.
  - The 8-thread race moves to `.jvm-native` tests, so it runs on JVM and Native; the two-process race stays JVM-only.
  - `WvletCatalogCompactTest` moves back to shared `wvlet-cli-core` tests and also reads the table back (`from d.main.orders`) and runs `call d.compact()`, so the end-to-end flow runs on all three platforms; plus a check of the npm CLI in a real `node` run.
- **Docs:** reword the "JVM CLI with local folders only" lines to "every CLI (JVM, npm, Native), local folders only; not the browser playground" (skill syntax reference, `for-ai-agents.md`, L-Store page, cli-reference). `design/engine.md` and `design/platforms.md` name the per-platform storage (platforms.md also stops saying npm/Native reject `catalog`, since `catalog compact` is shared), and the `LocalLogStorage` scaladoc drops "JVM only".

## Alternatives and Why Not?

- **Hand-written POSIX bindings on Native (`link`, `fsync`, `rename`).** Duplicates what javalib already does correctly, and needs separate Windows code.
- **Build it on uni's `FileSystem`.** No hard link or `fsync`; adding them to uni first means a uni release before this PR.
- **Put-if-absent via `open(O_CREAT|O_EXCL)` and write in place on Node.** A crash mid-write leaves a partial log record under its final name; the link keeps the record whole.

## Preferences learned

- Context: where JVM+Native shared storage code lives. Chose: the existing main-only `jvm-native` folder. User chose: uni's layout (`.jvm-native` main and test, one `jvmNativeSharedSources` setting). Principle: follow the sibling project's established convention for cross-platform layout (recorded in design/platforms.md).
