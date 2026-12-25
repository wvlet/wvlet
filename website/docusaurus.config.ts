import type {PrismTheme} from 'prism-react-renderer';
import type {Config} from '@docusaurus/types';
import type * as Preset from '@docusaurus/preset-classic';
import {execSync} from 'node:child_process';
import vscodePackage from '../vscode-wvlet/package.json';
import sidebars from './sidebars';
import wvletResults from './src/remark/wvletResults.mjs';

// The current Wvlet release for structured data: the latest stable release tag. Releases are cut by
// tags alone (see design/releasing.md), so package.json's version is only a fallback for checkouts
// without tags.
function latestReleaseVersion(): string {
  try {
    return execSync("git describe --tags --abbrev=0 --match 'v[0-9]*' --exclude 'v*-*'", {
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'ignore'],
    })
      .trim()
      .replace(/^v/, '');
  } catch {
    return vscodePackage.version;
  }
}
const wvletVersion: string = latestReleaseVersion();
const siteDescription =
  'Wvlet is a flow-style query language that compiles to SQL for DuckDB, Trino, Snowflake, and Hive. ' +
  'Queries read top-to-bottom in data-processing order, so humans and AI agents can add a step without rewriting nested SQL.';

// Doc ids in sidebar order, so llms-full.txt reads in the same order as the docs sidebar.
// Patterns carry the docs/ prefix: the plugin matches a slash-free pattern such as 'index.md'
// against every file's base name.
function sidebarDocIds(items: unknown[]): string[] {
  return items.flatMap((item) => {
    if (typeof item === 'string') return [item];
    const entry = item as {type?: string; id?: string; link?: {type?: string; id?: string}; items?: unknown[]};
    if (entry.type === 'doc' && entry.id) return [entry.id];
    if (entry.type === 'category') {
      const link = entry.link?.type === 'doc' && entry.link.id ? [entry.link.id] : [];
      return [...link, ...sidebarDocIds(entry.items ?? [])];
    }
    return [];
  });
}
const llmsIncludeOrder = [
  'docs/for-ai-agents.md',
  ...sidebarDocIds(sidebars.bookSidebar as unknown[]).map((id) => `docs/${id}.md`),
  ...sidebarDocIds(sidebars.tutorialSidebar as unknown[]).map((id) => `docs/${id}.md`),
];

// Pages that moved: old URL -> new URL, so external links keep working.
const docRedirects = [
  {from: '/docs/usage/wvlet-engine', to: '/docs/engines/wvlet-engine'},
  {from: '/docs/usage/duckdb', to: '/docs/engines/duckdb'},
  {from: '/docs/usage/trino', to: '/docs/engines/trino'},
  {from: '/docs/usage/snowflake', to: '/docs/engines/snowflake'},
  {from: '/docs/syntax/query-syntax', to: '/docs/syntax/'},
  {from: '/docs/syntax/stdlib-reference', to: '/docs/syntax/stdlib'},
  {from: '/docs/book/each-line-returns-a-table', to: '/docs/book/table-flow/'},
  {from: '/docs/book/every-value-has-a-type', to: '/docs/book/common-concepts/'},
  {from: '/docs/book/groups-hold-rows', to: '/docs/book/aggregation/'},
  {from: '/docs/book/windows-keep-rows', to: '/docs/book/window-functions/'},
  {from: '/docs/book/joins-pair-rows', to: '/docs/book/combining-tables/'},
  {from: '/docs/book/values-in-values', to: '/docs/book/arrays-and-structs/'},
  {from: '/docs/book/names-stand-for-queries', to: '/docs/book/naming-queries/'},
  {from: '/docs/book/types-describe-tables', to: '/docs/book/types-and-traits/'},
];

// Site-wide structured data for search engines and AI search.
const jsonLd = {
  '@context': 'https://schema.org',
  '@type': ['SoftwareApplication', 'SoftwareSourceCode'],
  name: 'Wvlet',
  alternateName: 'wvlet',
  description: siteDescription,
  url: 'https://wvlet.org/wvlet/',
  codeRepository: 'https://github.com/wvlet/wvlet',
  license: 'https://www.apache.org/licenses/LICENSE-2.0',
  softwareVersion: wvletVersion,
  version: wvletVersion,
  applicationCategory: 'DeveloperApplication',
  operatingSystem: 'macOS, Linux, Windows',
  programmingLanguage: ['Wvlet', 'SQL', 'Scala'],
  keywords: 'query language, SQL, flow-style, DuckDB, Trino, Snowflake, data modeling, AI agents',
  offers: {'@type': 'Offer', price: '0', priceCurrency: 'USD'},
  author: {'@type': 'Organization', name: 'wvlet.org', url: 'https://wvlet.org/'},
};

/**
 * Code colors come from the --wv-code-* variables in src/css/custom.css, so one theme follows
 * light and dark mode (no flash on load), and the top page's dark code windows can override them.
 */
const v = (name: string) => `var(--wv-code-${name})`;
const wvletPrismTheme: PrismTheme = {
  plain: {color: v('fg'), backgroundColor: v('bg')},
  styles: [
    {types: ['comment', 'prolog', 'doctype', 'cdata', 'doctag'], style: {color: v('comment'), fontStyle: 'italic'}},
    {types: ['punctuation', 'interpolation-punctuation', 'template-punctuation'], style: {color: v('punct')}},
    {types: ['keyword', 'atrule', 'important', 'rule'], style: {color: v('keyword'), fontWeight: '600'}},
    {types: ['string', 'char', 'template-string', 'attr-value', 'url', 'inserted'], style: {color: v('string')}},
    {types: ['number', 'boolean'], style: {color: v('number')}},
    {types: ['function', 'function-definition', 'class-name', 'builtin'], style: {color: v('function')}},
    {types: ['constant', 'symbol', 'tag', 'property', 'deleted', 'selector', 'attr-name'], style: {color: v('constant')}},
    {types: ['operator', 'entity'], style: {color: v('operator')}},
    {types: ['variable', 'annotation', 'regex', 'parameter', 'interpolation'], style: {color: v('variable')}},
  ],
};

const config: Config = {
  title: 'Wvlet',
  tagline: 'Wvlet: A New Flow-Style Query Language',
  favicon: 'img/favicon.ico',
  // Vector favicon for browsers that support it; `favicon` above stays the ICO fallback.
  // headTags hrefs are used verbatim, so the baseUrl is included explicitly.
  headTags: [
    {
      tagName: 'link',
      attributes: {
        rel: 'icon',
        type: 'image/svg+xml',
        href: '/wvlet/img/logos/wvlet-icon.svg',
      },
    },
    {
      tagName: 'script',
      attributes: {type: 'application/ld+json'},
      innerHTML: JSON.stringify(jsonLd),
    },
  ],

  // Set the production url of your site here
  url: 'https://wvlet.org',
  // Set the /<baseUrl>/ pathname under which your site is served
  // For GitHub pages deployment, it is often '/<projectName>/'
  baseUrl: '/wvlet/',

  // GitHub pages deployment config.
  // If you aren't using GitHub pages, you don't need these.
  organizationName: 'wvlet', // Usually your GitHub org/user name.
  projectName: 'wvlet', // Usually your repo name.

  onBrokenLinks: 'throw',
  onBrokenMarkdownLinks: 'warn',

  // Even if you don't use internationalization, you can use this field to set
  // useful metadata like html lang. For example, if your site is Chinese, you
  // may want to replace "en" with "zh-Hans".
  i18n: {
    defaultLocale: 'en',
    locales: ['en'],
  },

  markdown: {
    mermaid: true,
  },
  themes: ['@docusaurus/theme-mermaid'],
  clientModules: [
    './src/clientModules/diagramGradients.ts',
    './src/clientModules/reloadOnStaleChunk.ts',
    './src/clientModules/imageZoom.ts',
  ],

  plugins: [
    ['@docusaurus/plugin-client-redirects', {redirects: docRedirects}],
    [
      'docusaurus-plugin-llms',
      {
        title: 'Wvlet',
        description: siteDescription,
        version: wvletVersion,
        // Also write a .md copy of every doc page and link to those from llms.txt.
        generateMarkdownFiles: true,
        // MDX imports (e.g., Tabs) are build-time only and mean nothing to a reader.
        excludeImports: true,
        removeDuplicateHeadings: true,
        // Contributor docs stay on the site but are kept out of the agent-facing files.
        ignoreFiles: ['development/**'],
        includeOrder: llmsIncludeOrder,
        rootContent:
          'Start with the [Wvlet for AI Agents](https://wvlet.org/wvlet/docs/for-ai-agents.md) page: ' +
          'it has a syntax cheat sheet, a SQL-to-Wvlet mapping table, and common mistakes to avoid.',
      },
    ],
  ],

  presets: [
    [
      'classic',
      {
        docs: {
          sidebarPath: './sidebars.ts',
          // Shows the result of each ```wvlet run block before a reader clicks Run
          beforeDefaultRemarkPlugins: [wvletResults],
          // Read last-update dates from git; the sitemap uses them for <lastmod>.
          // CI checks out full history (fetch-depth: 0) so these are accurate.
          showLastUpdateTime: true,
          // Please change this to your repo.
          // Remove this to remove the "edit this page" links.
          editUrl:
            'https://github.com/wvlet/wvlet/tree/main/website/',
        },
        blog: {
          showReadingTime: true,
          beforeDefaultRemarkPlugins: [wvletResults],
          feedOptions: {
            type: ['rss', 'atom'],
            xslt: true,
          },
          // Please change this to your repo.
          // Remove this to remove the "edit this page" links.
          editUrl:
            'https://github.com/wvlet/wvlet/tree/main/website/',
          // Useful options to enforce blogging best practices
          onInlineTags: 'warn',
          onInlineAuthors: 'warn',
          onUntruncatedBlogPosts: 'warn',
        },
        theme: {
          customCss: './src/css/custom.css',
        },
        sitemap: {
          lastmod: 'date',
          changefreq: null,
          priority: null,
        },
        gtag: {
          trackingID: 'G-55G099WF5N',
          anonymizeIP: true,
        }
      } satisfies Preset.Options,
    ],
  ],

  themeConfig: {
    // Replace with your project's social card
    image: 'img/logos/wvlet-banner-1280x640.png',
    navbar: {
      title: 'Wvlet',
      logo: {
        alt: 'Wvlet',
        src: 'img/logos/wvlet-icon.svg',
      },
      items: [
        {
          type: 'docSidebar',
          sidebarId: 'tutorialSidebar',
          position: 'left',
          label: 'Documentation',
        },
        {
          type: 'docSidebar',
          sidebarId: 'bookSidebar',
          position: 'left',
          label: 'Book',
        },
        {
          to: '/docs/engines/',
          position: 'left',
          label: 'Run Anywhere',
        },
        {
          href: '/docs/syntax/',
          position: 'left',
          label: 'Syntax',
        },
        {
          to: '/docs/for-ai-agents',
          position: 'left',
          label: 'For AI Agents',
        },
        {
          href: 'pathname:///playground/',
          position: 'left',
          label: 'Playground',
        },
        {to: '/blog', label: 'Blog', position: 'left'},
        {
          href: 'https://github.com/orgs/wvlet/projects/2/views/2',
          label: 'Roadmap',
          position: 'right',
        },
        {
          href: 'https://github.com/wvlet/wvlet',
          label: 'GitHub',
          position: 'right',
          className: 'header-github-link',
        },
      ],
    },
    footer: {
      style: 'dark',
      links: [
        {
          title: 'Docs',
          items: [
            {
              label: 'Documentation',
              to: '/docs/',
            },
            {
              label: 'Quick Start',
              to: '/docs/syntax/quick-start',
            },
            {
              label: 'Run Wvlet Anywhere',
              to: '/docs/engines/',
            },
            {
              href: 'https://github.com/wvlet/wvlet/releases',
              label: 'Release Notes',
            },
          ],
        },
        {
          title: 'Community',
          items: [
            {
              label: 'Stack Overflow',
              href: 'https://stackoverflow.com/questions/tagged/wvlet',
            },
            {
              label: 'Discord',
              href: 'https://discord.gg/vJBXRfEeNQ',
            },
            {
              label: 'X',
              href: 'https://x.com/wvlet_lang',
            },
          ],
        },
        {
          title: 'More',
          items: [
            {
              label: 'Blog',
              to: '/blog',
            },
            {
              label: 'GitHub',
              href: 'https://github.com/wvlet/wvlet',
            },
          ],
        },
      ],
      copyright: `Copyright © ${new Date().getFullYear()} wvlet.org. Built with Docusaurus.`,
    },
    // Mermaid measures labels with this font, so it must match the font the page renders them in.
    mermaid: {
      options: {
        fontFamily:
          "-apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, 'Helvetica Neue', Arial, sans-serif",
      },
    },
    prism: {
      theme: wvletPrismTheme,
      darkTheme: wvletPrismTheme,
      additionalLanguages: ['sql', 'antlr4', 'bash'],
    },
    algolia: {
      // The application ID provided by Algolia
      appId: 'XY6KZ8HC00',

      // Public API key: it is safe to commit it
      apiKey: '67fdbb927f084c7d029b3db8108202b6',

      indexName: 'wvlet',

      // Optional: see doc section below
      contextualSearch: true,

      // Optional: Algolia search parameters
      searchParameters: {},

      // Optional: path for search page that enabled by default (`false` to disable it)
      searchPagePath: 'search',

      // Optional: whether the insights feature is enabled or not on Docsearch (`false` by default)
      insights: false,
    },
  } satisfies Preset.ThemeConfig,
};

export default config;
