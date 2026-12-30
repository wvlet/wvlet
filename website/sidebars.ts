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
    {
      type: 'category',
      label: '1. Getting Started',
      link: {type: 'doc', id: 'book/getting-started/index'},
      items: [
        'book/getting-started/installation',
        'book/getting-started/hello-wvlet',
        'book/getting-started/query-files',
      ],
    },
    'book/first-question/index',
    {
      type: 'category',
      label: '3. Understanding Table Flow',
      link: {type: 'doc', id: 'book/table-flow/index'},
      items: [
        'book/table-flow/line-results',
        'book/table-flow/available-columns',
        'book/table-flow/line-order',
      ],
    },
    {
      type: 'category',
      label: '4. Common Query Concepts',
      link: {type: 'doc', id: 'book/common-concepts/index'},
      items: [
        'book/common-concepts/filtering-and-sorting',
        'book/common-concepts/changing-columns',
        'book/common-concepts/data-types',
        'book/common-concepts/null-values',
        'book/common-concepts/conditions',
        'book/common-concepts/comments',
      ],
    },
    {
      type: 'category',
      label: '5. Grouping and Aggregation',
      link: {type: 'doc', id: 'book/aggregation/index'},
      items: [
        'book/aggregation/group-by-and-agg',
        'book/aggregation/filtering-groups',
        'book/aggregation/pivot',
      ],
    },
    {
      type: 'category',
      label: '6. Window Functions',
      link: {type: 'doc', id: 'book/window-functions/index'},
      items: [
        'book/window-functions/running-totals',
        'book/window-functions/ranking-rows',
        'book/window-functions/window-frames',
      ],
    },
    {
      type: 'category',
      label: '7. Combining Tables',
      link: {type: 'doc', id: 'book/combining-tables/index'},
      items: [
        'book/combining-tables/joins',
        'book/combining-tables/left-joins',
        'book/combining-tables/concat',
      ],
    },
    {
      type: 'category',
      label: '8. Arrays and Structs',
      link: {type: 'doc', id: 'book/arrays-and-structs/index'},
      items: [
        'book/arrays-and-structs/arrays-and-unnest',
        'book/arrays-and-structs/structs',
        'book/arrays-and-structs/lambdas',
      ],
    },
    {
      type: 'category',
      label: '9. Naming and Reusing Queries',
      link: {type: 'doc', id: 'book/naming-queries/index'},
      items: [
        'book/naming-queries/val-and-with',
        'book/naming-queries/models',
        'book/naming-queries/functions',
        'book/naming-queries/project-files',
      ],
    },
    {
      type: 'category',
      label: '10. Types and Traits',
      link: {type: 'doc', id: 'book/types-and-traits/index'},
      items: [
        'book/types-and-traits/declaring-tables',
        'book/types-and-traits/typed-parameters',
        'book/types-and-traits/traits',
      ],
    },
    {
      type: 'category',
      label: '11. Storing Tables',
      link: {type: 'doc', id: 'book/storing-tables/index'},
      items: [
        'book/storing-tables/files-and-session-tables',
        'book/storing-tables/databases',
        'book/storing-tables/changing-rows',
        'book/storing-tables/table-versions',
      ],
    },
    {
      type: 'category',
      label: '12. Writing Tests',
      link: {type: 'doc', id: 'book/writing-tests/index'},
      items: [
        'book/writing-tests/how-to-write-tests',
        'book/writing-tests/logic-and-data',
      ],
    },
    {
      type: 'category',
      label: '13. Project: Building a Sales Report',
      link: {type: 'doc', id: 'book/sales-report/index'},
      items: [
        'book/sales-report/looking-at-the-data',
        'book/sales-report/cleaning-the-orders',
        'book/sales-report/adding-up-each-city',
        'book/sales-report/testing-the-report',
        'book/sales-report/saving-the-report',
      ],
    },
    {
      type: 'category',
      label: '14. Building Pipelines',
      link: {type: 'doc', id: 'book/pipelines/index'},
      items: [
        'book/pipelines/saved-models',
        'book/pipelines/wvlet-build',
        'book/pipelines/incremental-models',
      ],
    },
    {
      type: 'category',
      label: '15. Running Flows',
      link: {type: 'doc', id: 'book/flows/index'},
      items: [
        'book/flows/stages',
        'book/flows/handling-failures',
        'book/flows/schedules',
      ],
    },
    {
      type: 'category',
      label: '16. Using Other Engines',
      link: {type: 'doc', id: 'book/other-engines/index'},
      items: [
        'book/other-engines/connectors',
        'book/other-engines/queries-across-databases',
      ],
    },
    {
      type: 'category',
      label: '17. Advanced Features',
      link: {type: 'doc', id: 'book/advanced-features/index'},
      items: [
        'book/advanced-features/text-and-vector-search',
        'book/advanced-features/intervals',
        'book/advanced-features/graphs',
        'book/advanced-features/user-defined-functions',
      ],
    },
    {
      type: 'category',
      label: '18. Final Project: A Daily Report',
      link: {type: 'doc', id: 'book/final-project/index'},
      items: [
        'book/final-project/raw-files',
        'book/final-project/order-lines',
        'book/final-project/daily-report',
        'book/final-project/building-tables',
        'book/final-project/nightly-flow',
      ],
    },
    {
      type: 'category',
      label: 'Appendix',
      link: {type: 'doc', id: 'book/appendix/index'},
      items: [
        'book/appendix/keywords',
        'book/appendix/operators',
        'book/appendix/coming-from-sql',
        'book/appendix/editors-and-tools',
      ],
    },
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
        'engines/hive',
        'engines/which-engine',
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
            'bindings/rust',
            'bindings/c',
            'bindings/typescript',
            'bindings/query-history',
          ],
        },
        {
          type: 'category',
          label: 'Server and Cluster',
          link: {type: 'doc', id: 'usage/remote-server'},
          items: [
            'usage/server-setup',
            'usage/aws',
            'usage/team-server',
            'usage/http-api',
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
      items: ['syntax/model-pipelines', 'syntax/flow', 'syntax/coming-from-dbt'],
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
