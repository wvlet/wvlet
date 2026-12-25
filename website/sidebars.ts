import type {SidebarsConfig} from '@docusaurus/plugin-content-docs';

/**
 * The docs sidebar follows a reader's tasks: get started, choose where to run, learn the language,
 * keep tables, build pipelines, connect data sources, then tools and internals. Doc ids are file paths under docs/
 * without the extension, so a page can sit in any category without moving its file (and changing
 * its URL). List every new page here: docusaurus.config.ts derives the llms-full.txt order from
 * this list. When a page moves, add a redirect from its old URL in docusaurus.config.ts.
 */
const sidebars: SidebarsConfig = {
  // The Wvlet Book teaches the language in chapter order. It is separate from the reference docs.
  bookSidebar: [
    'book/index',
    'book/getting-started',
    'book/first-question',
    'book/each-line-returns-a-table',
    'book/every-value-has-a-type',
    'book/groups-hold-rows',
    'book/windows-keep-rows',
    'book/joins-pair-rows',
    'book/values-in-values',
    'book/names-stand-for-queries',
    'book/types-describe-tables',
    'book/where-tables-live',
    'book/tests-check-one-line',
    'book/sales-report-project',
    'book/builds-save-models',
    'book/flows-handle-time-and-failure',
    'book/engines-run-queries',
    'book/final-project',
  ],
  tutorialSidebar: [
    {
      type: 'category',
      label: 'Get Started',
      collapsed: false,
      items: [
        'index',
        'why-wvlet',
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
      label: 'Run Wvlet Anywhere',
      collapsed: false,
      items: [
        'engines/index',
        {
          type: 'category',
          label: 'Wvlet Engine',
          link: {type: 'doc', id: 'engines/wvlet-engine'},
          items: ['engines/wvlet-engine-performance', 'engines/wvlet-engine-gpu'],
        },
        'engines/duckdb',
        'engines/trino',
        'engines/snowflake',
        'usage/cli',
        {
          type: 'category',
          label: 'Your Application',
          link: {type: 'doc', id: 'bindings/index'},
          items: [
            'engines/wvlet-engine-embedding',
            'bindings/python',
            'bindings/jvm',
            'bindings/jdbc',
            'bindings/c',
            'bindings/typescript',
          ],
        },
        {
          type: 'category',
          label: 'Server and Cluster',
          link: {type: 'doc', id: 'usage/remote-server'},
          items: [
            'usage/server-setup',
            'usage/ui',
            'engines/wvlet-engine-cluster',
            'engines/wvlet-engine-cluster-deploy',
          ],
        },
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
        'syntax/full-text-search',
        'syntax/vector-search',
        'syntax/hybrid-search',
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
      label: 'Connect Data Sources',
      link: {type: 'doc', id: 'connectors/index'},
      items: [
        'usage/connectors',
        'usage/federated-queries',
        'usage/federated-queries-reference',
        'connectors/iceberg-rest',
        'connectors/unity-catalog',
        'connectors/oltp',
        'usage/slack',
        'usage/catalog-import',
      ],
    },
    {
      type: 'category',
      label: 'CLI and Editors',
      items: ['usage/cli-reference', 'usage/vscode', 'development/syntax-highlighting'],
    },
    {
      type: 'category',
      label: 'Internals',
      items: [
        'development/design',
        'development/compiler-internals',
        'development/grammar',
        'development/sql-grammar',
        'development/build',
        'development/benchmark',
        'development/release',
      ],
    },
  ],
};

export default sidebars;
