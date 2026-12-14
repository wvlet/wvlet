import type {SidebarsConfig} from '@docusaurus/plugin-content-docs';

/**
 * The docs sidebar follows a reader's tasks: get started, learn the language, keep tables, build
 * pipelines, connect other databases and tools, then internals. Doc ids are file paths under docs/
 * without the extension, so a page can sit in any category without moving its file (and changing
 * its URL). List every new page here: docusaurus.config.ts derives the llms-full.txt order from
 * this list. When a page moves, add a redirect from its old URL in docusaurus.config.ts.
 */
const sidebars: SidebarsConfig = {
  // The Wvlet Book: chapters that teach the language in order, kept apart from the reference docs.
  bookSidebar: [
    'book/index',
    'book/getting-started',
    'book/first-analysis',
    'book/thinking-in-flows',
  ],
  tutorialSidebar: [
    {
      type: 'category',
      label: 'Get Started',
      collapsed: false,
      items: [
        'index',
        'usage/install',
        'syntax/quick-start',
        'syntax/coming-from-sql',
        'usage/playground',
        'usage/repl',
        'for-ai-agents',
      ],
    },
    {
      type: 'category',
      label: 'Language',
      link: {type: 'doc', id: 'syntax/index'},
      items: [
        'syntax/query-syntax',
        'syntax/window',
        'syntax/asof-join',
        'syntax/unnest',
        {
          type: 'category',
          label: 'Graphs',
          link: {type: 'doc', id: 'syntax/graphs'},
          items: ['syntax/connected-components', 'syntax/reachable'],
        },
        'syntax/intervals',
        'syntax/stdlib',
        'syntax/stdlib-reference',
        {
          type: 'category',
          label: 'User-Defined Functions',
          link: {type: 'doc', id: 'syntax/user-defined-functions'},
          items: ['syntax/udf-security'],
        },
      ],
    },
    {
      type: 'category',
      label: 'Tables and Databases',
      link: {type: 'doc', id: 'engines/wvlet-engine-tables'},
      items: [
        'usage/databases',
        'engines/wvlet-engine-lstore',
        'syntax/table-management',
        'engines/wvlet-engine-table-keys',
        'engines/wvlet-engine-sample-data',
        'engines/wvlet-engine-tables-reference',
      ],
    },
    {
      type: 'category',
      label: 'Pipelines',
      items: [
        'syntax/data-models',
        'syntax/model-pipelines',
        'syntax/flow',
        'syntax/test-syntax',
      ],
    },
    {
      type: 'category',
      label: 'Connectors',
      link: {type: 'doc', id: 'connectors/index'},
      items: [
        'usage/cli',
        'engines/duckdb',
        'engines/trino',
        'engines/snowflake',
        'connectors/oltp',
        'usage/connectors',
        'usage/federated-queries',
        'usage/federated-queries-reference',
        'usage/catalog-import',
      ],
    },
    {
      type: 'category',
      label: 'Tools and Integrations',
      items: [
        'usage/cli-reference',
        'usage/ui',
        'usage/vscode',
        'development/syntax-highlighting',
        'usage/slack',
        'usage/remote-server',
        {
          type: 'category',
          label: 'Language Bindings',
          link: {type: 'doc', id: 'bindings/index'},
          items: [
            'engines/wvlet-engine-embedding',
            'bindings/jvm',
            'bindings/jdbc',
            'bindings/c',
            'bindings/python',
            'bindings/typescript',
          ],
        },
      ],
    },
    {
      type: 'category',
      label: 'Internals',
      items: [
        {type: 'doc', id: 'engines/wvlet-engine', label: 'Wvlet Engine'},
        'development/compiler-internals',
        'development/design',
        'development/grammar',
        'development/sql-grammar',
        'engines/wvlet-engine-performance',
        'engines/wvlet-engine-gpu',
        {
          type: 'category',
          label: 'Contributing',
          items: ['development/build', 'development/benchmark', 'development/release'],
        },
      ],
    },
  ],
};

export default sidebars;
