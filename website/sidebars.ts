import type {SidebarsConfig} from '@docusaurus/plugin-content-docs';

/**
 * The docs sidebar follows a reader's tasks: get started, learn the language, keep tables, build
 * pipelines, connect other databases and tools, then internals. Doc ids are file paths under docs/
 * without the extension, so a page can sit in any category without moving its file (and changing
 * its URL). List every new page here: docusaurus.config.ts derives the llms-full.txt order from
 * this list. When a page moves, add a redirect from its old URL in docusaurus.config.ts.
 */
const sidebars: SidebarsConfig = {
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
      items: [
        'syntax/index',
        'syntax/how-queries-work',
        'syntax/rows-and-columns',
        'syntax/expressions',
        'syntax/aggregation',
        {
          type: 'category',
          label: 'Combining Tables',
          link: {type: 'doc', id: 'syntax/joins'},
          items: ['syntax/asof-join', 'syntax/unnest'],
        },
        'syntax/window',
        'syntax/data-models',
        'syntax/types',
        {
          type: 'category',
          label: 'Statements and Scripts',
          link: {type: 'doc', id: 'syntax/statements'},
          items: ['syntax/test-syntax'],
        },
        {
          type: 'category',
          label: 'Graphs',
          link: {type: 'doc', id: 'syntax/graphs'},
          items: ['syntax/connected-components', 'syntax/reachable'],
        },
        'syntax/intervals',
        'syntax/stdlib',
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
      link: {type: 'doc', id: 'syntax/pipelines'},
      items: ['syntax/model-pipelines', 'syntax/flow'],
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
        'connectors/iceberg-rest',
        'connectors/unity-catalog',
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
        'usage/server-setup',
        'usage/remote-server',
        'engines/wvlet-engine-cluster',
        'engines/wvlet-engine-cluster-deploy',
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
