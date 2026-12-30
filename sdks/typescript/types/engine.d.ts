// Type declarations of the Scala.js engine bundle, copied to lib-engine/main.d.ts by the sbt link

/** The methods return a `WorkerResponse` (src/protocol.ts) */
export declare const EngineRunner: {
  readonly cancelBuffer: SharedArrayBuffer | ArrayBuffer;
  open(configJson: string): object;
  query(text: string, optionsJson: string, isCancelled: () => boolean): object;
  openCursor(text: string, optionsJson: string, isCancelled: () => boolean): object;
  read(cursor: number, isCancelled: () => boolean): object;
  closeCursor(cursor: number): object;
  close(): object;
};
