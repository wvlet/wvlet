import * as path from 'path';
import { ExtensionContext, workspace } from 'vscode';
import {
  LanguageClient,
  LanguageClientOptions,
  ServerOptions,
  TransportKind,
} from 'vscode-languageclient/node';
import { registerQueryRunner } from './query';

let client: LanguageClient | undefined;

export function activate(context: ExtensionContext): void {
  const serverModule = context.asAbsolutePath(path.join('out', 'server.js'));

  const serverOptions: ServerOptions = {
    run: { module: serverModule, transport: TransportKind.ipc },
    debug: {
      module: serverModule,
      transport: TransportKind.ipc,
      options: { execArgv: ['--nolazy', '--inspect=6009'] },
    },
  };

  const clientOptions: LanguageClientOptions = {
    documentSelector: [
      { scheme: 'file', language: 'wvlet' },
      { scheme: 'untitled', language: 'wvlet' },
    ],
    middleware: {
      // Queries don't run in Restricted Mode, so there is nothing to offer
      provideCodeLenses: (document, token, next) =>
        workspace.isTrusted ? next(document, token) : [],
    },
  };

  client = new LanguageClient(
    'wvletLanguageServer',
    'Wvlet Language Server',
    serverOptions,
    clientOptions
  );

  client.start();
  registerQueryRunner(context);
}

export function deactivate(): Thenable<void> | undefined {
  if (!client) {
    return undefined;
  }
  return client.stop();
}
