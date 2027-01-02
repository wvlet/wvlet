---
description: "Install the wvlet command on macOS, Linux, or Windows, and check the version."
sidebar_label: "1.1 Installation"
title: "Installation"
---

# Installation

On an Apple silicon Mac or on Linux, install Wvlet with [Homebrew](https://brew.sh/):

```bash
brew install wvlet/wvlet/wvlet
```

On Windows or an Intel Mac, use npm with Node.js 22 or later:

```bash
npm install -g @wvlet/cli
```

[Installation](../../usage/install.md) lists the other packages. To check that the installation worked, ask for the version:

```bash
wvlet --version
```

The command prints `wvlet` and a version number.

You don't need a database. The `wvlet` command contains a query engine, and the engine has sample tables. If you can't install software on your computer, use the **Run** buttons instead.
