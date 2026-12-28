import Heading from '@theme/Heading';
import styles from './styles.module.css';

type FeatureItem = {
  title: string;
  description: React.ReactNode;
};

const FeatureList: FeatureItem[] = [
  {
    title: 'Analyze As You Write',
    description: (
      <>
        The flow-style query enables you to analyze data as you write queries for interactive data exploration. 
        Use our <a href='./docs/usage/repl'>interactive REPL</a> or write queries in <a href='https://marketplace.visualstudio.com/items?itemName=wvlet.wvlet'>VS Code</a> with 
        full syntax highlighting.
      </>
    ),
  },
    {
        title: 'Ready for AI Agents',
        description: (
            <>
                Wvlet ships <a href='./docs/for-ai-agents'>docs for AI agents</a> and a bundled agent
                skill, so coding agents can write, run, and debug Wvlet queries for you.
            </>
        )
    },
  {
    title: 'Functional Data Modeling',
    description: (
      <>
        Name a query as a <a href='./docs/syntax/data-models'>model</a>, reuse it in other queries, test it,
        keep its result <a href='./docs/syntax/model-pipelines'>as a table</a>, and run it on
        a schedule <a href='./docs/syntax/flow'>in a flow</a>.
      </>
    ),
  },
  {
        title: 'Cross-SQL Engine Support',
        description: (
            <>
                Wvlet consumes the differences between SQL engines,
                such as <a href='https://duckdb.org'>DuckDB</a>, <a href='https://trino.io/'>Trino</a>, <a href={'https://apache.hive.org/'}>Hive</a>, etc.
                You can choose the SQL engine that fits the data size and the expected query
                performance.
            </>
        ),
  },
  {
      title: 'Extensible',
      description: (
         <>
              Wvlet is extensible with table-value functions or compiler-plugins to add your custom
             query rewrite rules.
          </>
      ),
  },
    {
        title: 'Free and Open Source',
        description: (
            <>
                We believe in the power of open-source software and want to help you to exploit more values from your data and queries written with Wvlet.
                Wvlet is free to use and open-sourced under the <a href='https://www.apache.org/licenses/LICENSE-2.0'>Apache License, Version 2.0 (APL2)</a> license.
            </>
        )
    },
];

// Hue offsets around the Wvlet teal, one per card's accent band.
const bandHues = [186, 196, 190, 206, 182, 200];

function Feature({title, description, idx}: FeatureItem & {idx: number}) {
  return (
    <article className={styles.card} style={{'--c': `${bandHues[idx % bandHues.length]} 80% 42%`} as React.CSSProperties}>
      <span className={styles.num}>{String(idx + 1).padStart(2, '0')}</span>
      <Heading as="h3">{title}</Heading>
      <p>{description}</p>
    </article>
  );
}

export default function HomepageFeatures(): React.ReactNode {
  return (
    <section className={styles.features}>
      <div className={styles.head}>
        <p className={styles.kicker}>What you get</p>
        <h2>
          Queries as <em>reusable building blocks</em>
        </h2>
      </div>
      <div className={styles.grid}>
        {FeatureList.map((props, idx) => (
          <Feature key={idx} idx={idx} {...props} />
        ))}
      </div>
    </section>
  );
}
