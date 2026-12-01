import { ChildProcess, fork } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import * as os from 'node:os';
import * as path from 'node:path';
import * as vscode from 'vscode';
import { EditorResponse, errorResponse, RunReply, RunRequest } from './protocol';

const VIEW_ID = 'wvlet.results';

// A query that has not stopped this long after Cancel gets a Force Stop button
const FORCE_STOP_DELAY_MS = 2000;

type ViewMessage =
  | { type: 'idle'; message: string }
  | { type: 'running'; title: string; startedAt: number }
  | { type: 'cancelling'; canForceStop: boolean }
  | { type: 'result'; response: EditorResponse; elapsedMs: number; title: string };

interface Run {
  id: number;
  title: string;
  startedAt: number;
  document: vscode.Uri;
  documentPath: string;
  baseDir: string;
  forceStopTimer?: NodeJS.Timeout;
}

/** Runs queries in the runner process and shows their results */
class QueryController implements vscode.Disposable, vscode.WebviewViewProvider {
  private process: ChildProcess | undefined;
  private running: Run | undefined;
  // The run the view shows, which its links belong to
  private shown: Run | undefined;
  private view: vscode.WebviewView | undefined;
  private lastMessage: ViewMessage = {
    type: 'idle',
    message: 'Run a query from a .wv file to see its results here.',
  };
  private nextId = 1;
  private readonly log = vscode.window.createOutputChannel('Wvlet Query Runner');

  constructor(private readonly context: vscode.ExtensionContext) {}

  async run(document: vscode.TextDocument, position?: vscode.Position): Promise<void> {
    if (!vscode.workspace.isTrusted) {
      this.post({
        type: 'idle',
        message:
          'Queries are off in Restricted Mode, since they can read and write files. Trust this workspace to run them.',
      });
      await this.reveal();
      return;
    }
    if (this.running) {
      vscode.window.showInformationMessage('A Wvlet query is already running. Cancel it first.');
      return;
    }
    const isFile = document.uri.scheme === 'file';
    if (!isFile && document.uri.scheme !== 'untitled') {
      vscode.window.showWarningMessage('Wvlet queries run only from files on this machine.');
      return;
    }
    // The same folder as the language server's
    const folder = vscode.workspace.workspaceFolders?.find((f) => f.uri.scheme === 'file');
    const baseDir =
      folder?.uri.fsPath ?? (isFile ? path.dirname(document.uri.fsPath) : os.homedir());
    const documentPath = (isFile ? document.uri.fsPath : `${document.uri.path}.wv`).replace(
      /\\/g,
      '/'
    );
    const name = path.basename(document.uri.path);
    const run: Run = {
      id: this.nextId++,
      title: position ? `${name}:${position.line + 1}` : name,
      startedAt: Date.now(),
      document: document.uri,
      documentPath,
      baseDir,
    };
    this.running = run;
    this.shown = run;
    vscode.commands.executeCommand('setContext', 'wvlet.running', true);
    this.post({ type: 'running', title: run.title, startedAt: run.startedAt });

    const request: RunRequest = {
      type: 'run',
      id: run.id,
      text: document.getText(),
      path: documentPath,
      baseDir,
      hasWorkspace: folder !== undefined,
      line: position ? position.line + 1 : 0,
      column: position ? position.character + 1 : 0,
      maxRows: vscode.workspace.getConfiguration('wvlet').get<number>('maxRows', 1000),
    };
    this.ensureProcess().send(request, (e) => {
      if (e) {
        this.finish(run, errorResponse(`The query runner is not available: ${e.message}`));
      }
    });
    await this.reveal();
  }

  private async reveal(): Promise<void> {
    await vscode.commands.executeCommand(`${VIEW_ID}.focus`, { preserveFocus: true });
  }

  cancel(): void {
    const run = this.running;
    if (!run || run.forceStopTimer) {
      return;
    }
    this.process?.send({ type: 'cancel', id: run.id });
    this.post({ type: 'cancelling', canForceStop: false });
    run.forceStopTimer = setTimeout(
      () => this.post({ type: 'cancelling', canForceStop: true }),
      FORCE_STOP_DELAY_MS
    );
  }

  /** End the process, and with it the in-memory tables */
  restart(message: string): void {
    const process = this.process;
    this.process = undefined;
    process?.kill('SIGKILL');
    if (this.running) {
      this.finish(this.running, {
        status: 'cancelled',
        outputs: [{ kind: 'text', message }],
      });
    } else {
      this.post({ type: 'idle', message });
    }
  }

  private ensureProcess(): ChildProcess {
    if (this.process) {
      return this.process;
    }
    const child = fork(this.context.asAbsolutePath(path.join('out', 'runner.js')), [], {
      silent: true,
      // The extension host's own flags (e.g. --inspect) are not for the runner
      execArgv: [],
    });
    this.process = child;
    child.stdout?.on('data', (d) => this.log.append(String(d)));
    child.stderr?.on('data', (d) => this.log.append(String(d)));
    child.on('message', (reply: RunReply) => {
      if (this.running?.id === reply.id) {
        this.finish(this.running, reply.response);
      }
    });
    const ended = (reason: string) => {
      // A process ended by restart() is not the current one any more
      if (this.process !== child) {
        return;
      }
      this.process = undefined;
      const message =
        `The query runner stopped (${reason}), and its in-memory tables are lost. ` +
        'See the "Wvlet Query Runner" output.';
      if (this.running) {
        this.finish(this.running, errorResponse(message));
      } else {
        // The view keeps the rows the user may be reading
        vscode.window.showWarningMessage(message);
      }
      // An error other than that of starting it leaves the process alive
      child.kill('SIGKILL');
    };
    child.on('error', (e) => ended(e.message));
    child.on('exit', (code, signal) => ended(signal ?? `exit code ${code}`));
    return child;
  }

  private finish(run: Run, response: EditorResponse): void {
    if (this.running !== run) {
      return;
    }
    clearTimeout(run.forceStopTimer);
    this.running = undefined;
    vscode.commands.executeCommand('setContext', 'wvlet.running', false);
    this.post({
      type: 'result',
      response,
      elapsedMs: Date.now() - run.startedAt,
      title: run.title,
    });
  }

  private post(message: ViewMessage): void {
    this.lastMessage = message;
    this.view?.webview.postMessage(message);
  }

  private async open(file: string, line: number, column: number): Promise<void> {
    const run = this.shown;
    if (!run) {
      return;
    }
    const uri =
      file === run.documentPath ? run.document : vscode.Uri.file(path.resolve(run.baseDir, file));
    const position = new vscode.Position(Math.max(0, line - 1), Math.max(0, column - 1));
    await vscode.window.showTextDocument(uri, {
      selection: new vscode.Range(position, position),
    });
  }

  resolveWebviewView(view: vscode.WebviewView): void {
    this.view = view;
    const media = vscode.Uri.joinPath(this.context.extensionUri, 'media');
    const webview = view.webview;
    webview.options = { enableScripts: true, localResourceRoots: [media] };
    const uri = (name: string) => webview.asWebviewUri(vscode.Uri.joinPath(media, name));
    const nonce = randomBytes(16).toString('hex');
    webview.onDidReceiveMessage((m) => {
      switch (m.type) {
        case 'ready':
          webview.postMessage(this.lastMessage);
          break;
        case 'cancel':
          this.cancel();
          break;
        case 'forceStop':
          this.restart('The query was stopped. Tables saved in memory are lost.');
          break;
        case 'open':
          this.open(String(m.path), Number(m.line), Number(m.column)).then(undefined, (e) =>
            this.log.appendLine(String(e))
          );
          break;
      }
    });
    view.onDidDispose(() => (this.view = undefined));
    webview.html = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src ${webview.cspSource}; script-src 'nonce-${nonce}';">
<link rel="stylesheet" href="${uri('results.css')}">
</head>
<body>
<header id="status"></header>
<main id="outputs"></main>
<script nonce="${nonce}" src="${uri('results.js')}"></script>
</body>
</html>`;
  }

  dispose(): void {
    clearTimeout(this.running?.forceStopTimer);
    const process = this.process;
    this.process = undefined;
    process?.kill('SIGKILL');
    this.log.dispose();
  }
}

/** Register the commands that run queries and the view of their results */
export function registerQueryRunner(context: vscode.ExtensionContext): void {
  const controller = new QueryController(context);

  const activeDocument = () => {
    const document = vscode.window.activeTextEditor?.document;
    return document?.languageId === 'wvlet' ? document : undefined;
  };

  context.subscriptions.push(
    controller,
    vscode.window.registerWebviewViewProvider(VIEW_ID, controller, {
      webviewOptions: { retainContextWhenHidden: true },
    }),
    // A code lens passes the position of its statement; the keys and the title button don't (the
    // latter passes the resource only)
    vscode.commands.registerCommand(
      'wvlet.runStatement',
      async (uri?: string | vscode.Uri, line?: number, character?: number) => {
        if (typeof uri === 'string' && line !== undefined && character !== undefined) {
          const document = await vscode.workspace.openTextDocument(vscode.Uri.parse(uri));
          await controller.run(document, new vscode.Position(line, character));
        } else {
          const document = activeDocument();
          if (document) {
            await controller.run(document, vscode.window.activeTextEditor!.selection.active);
          }
        }
      }
    ),
    vscode.commands.registerCommand('wvlet.runAll', async () => {
      const document = activeDocument();
      if (document) {
        await controller.run(document);
      }
    }),
    vscode.commands.registerCommand('wvlet.cancelQuery', () => controller.cancel()),
    vscode.commands.registerCommand('wvlet.restartSession', () =>
      controller.restart('The query session was restarted. Tables saved in memory are gone.')
    )
  );
}
