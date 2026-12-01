# Wvlet for VS Code

This extension provides syntax highlighting and language support for the Wvlet query language in Visual Studio Code.

## Features

- **Syntax Highlighting**: Full syntax highlighting for `.wv` files including:
  - Keywords and control structures
  - Data types and type annotations
  - Operators and expressions
  - String literals with interpolation support
  - Numeric literals (integers, floats, hex)
  - Comments (single-line `--` and multi-line `---`)

- **Language Configuration**: 
  - Bracket matching and auto-closing
  - Comment toggling
  - Word pattern recognition

- **Run Queries**: click **Run** above a query or press `Cmd+Enter` / `Ctrl+Enter` to run it on the built-in Wvlet engine, over local Parquet, CSV, JSON, and Iceberg data. Rows, test results, and errors appear in the **Wvlet Results** view. Nothing else needs to be installed.

- **Language Server**:
  - Inline compilation diagnostics (errors and warnings as you type)
  - Document outline (models, types, vals, and flows)
  - Code completion for keywords, in-file models, and column names
  - Hover with type information for columns and expressions, and signatures for models and types
  - Go-to-definition for models and types

  Language server features currently resolve symbols within the same file only.

## Supported File Extensions

- `.wv` - Wvlet query files

## Installation

### From VS Code Marketplace (Recommended)

Install directly from the [VS Code Marketplace](https://marketplace.visualstudio.com/items?itemName=wvlet.wvlet) or search for "Wvlet" in the Extensions view (`Ctrl+Shift+X`) within VS Code.

### From Source

1. Clone the repository
2. Install dependencies from the root directory: `pnpm install`
3. Build the extension: `pnpm run build-vscode-extension`
4. The packaged `.vsix` file will be created in `vscode-wvlet/`

## Development

To contribute to this extension:

1. Clone the Wvlet repository
2. Install dependencies from the root: `pnpm install`
3. Make your changes in `vscode-wvlet/`
4. Test by opening `vscode-wvlet/` in VS Code and pressing `F5` to launch a new window with the extension loaded
5. Build the extension: `pnpm run build-vscode-extension`

## License

Licensed under the Apache License, Version 2.0. See the main Wvlet repository for details.

## Links

- [Wvlet Project](https://wvlet.org)
- [GitHub Repository](https://github.com/wvlet/wvlet)
- [Documentation](https://wvlet.org/docs)