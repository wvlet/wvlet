import React, {type ReactNode} from 'react';
import Link from '@docusaurus/Link';
import useBrokenLinks from '@docusaurus/useBrokenLinks';
import HighlightInlineCode from '@site/src/components/HighlightInlineCode';
import styles from './styles.module.css';

/**
 * The functions of a category as chips linking to their entries, like the playground's Functions
 * page. Each item is [entry id, label], with the label as `name(args)`.
 */
export function StdlibIndex({items}: {items: [string, string][]}): ReactNode {
  return (
    <div className={styles.chips}>
      {items.map(([id, label], i) => {
        const open = label.indexOf('(');
        const name = open < 0 ? label : label.slice(0, open);
        return (
          <Link key={i} className={styles.chip} to={`#${id}`}>
            <span className={styles.chipName}>{name}</span>
            {open >= 0 && <span className={styles.chipArgs}>{label.slice(open)}</span>}
          </Link>
        );
      })}
    </div>
  );
}

/** The types a function is called on and the engines it is limited to */
export function StdlibMeta({on, engines}: {on?: string; engines?: string}): ReactNode {
  const parts = [on && `On ${on}`, engines && `Only on ${engines}`].filter(Boolean);
  return <p className={styles.meta}>{parts.join(' · ')}</p>;
}

/**
 * One function of the generated stdlib reference (website/docs/syntax/stdlib-reference.md): its
 * signatures, description, and examples come in as Markdown children.
 */
export default function StdlibFn({id, children}: {id: string; children: ReactNode}): ReactNode {
  useBrokenLinks().collectAnchor(id);
  return (
    <div id={id} className={styles.fn}>
      <HighlightInlineCode>{children}</HighlightInlineCode>
    </div>
  );
}
