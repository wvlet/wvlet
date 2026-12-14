import React, {type ReactNode} from 'react';
import HighlightInlineCode from '@site/src/components/HighlightInlineCode';
import styles from './styles.module.css';

/**
 * One function of the generated stdlib reference (website/docs/syntax/stdlib-reference.md): its
 * signatures, description, and examples come in as Markdown children; `engines` names the engines
 * a specialized function runs on, and `types` the receiver types of a `T.` signature.
 */
export default function StdlibFn({
  engines,
  types,
  children,
}: {
  engines?: string;
  types?: string;
  children: ReactNode;
}): ReactNode {
  return (
    <div className={styles.fn}>
      <HighlightInlineCode>
        <div className={styles.body}>{children}</div>
      </HighlightInlineCode>
      {(engines || types) && (
        <div className={styles.meta}>
          {types && (
            <span className={styles.types}>
              T: <code>{types}</code>
            </span>
          )}
          {engines && <span className={styles.engines}>{engines}</span>}
        </div>
      )}
    </div>
  );
}
