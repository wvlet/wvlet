import React, {type ReactNode} from 'react';
import CodeInline from '@theme-original/CodeInline';
import type CodeInlineType from '@theme/CodeInline';
import type {WrapperProps} from '@docusaurus/types';
import {Highlight, type PrismTheme} from 'prism-react-renderer';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import {useInlineHighlight} from '@site/src/components/HighlightInlineCode';

type Props = WrapperProps<typeof CodeInlineType>;
type Token = {types: string[]; content: string; empty?: boolean};

/**
 * The Wvlet grammar leaves names plain. In short spans such as signatures, a name after `.` is a
 * method call and a name after a single `:` is a type, so color them that way.
 */
function refine(line: Token[]): Token[] {
  let prev = '';
  return line.map((token) => {
    const text = token.content;
    let t = token;
    if (token.types.includes('plain') || token.types.length === 0) {
      const m = /^[A-Za-z_][A-Za-z0-9_]*$/.exec(text.trim());
      if (m && prev === '.') t = {...token, types: ['function']};
      else if (m && prev === ':') t = {...token, types: ['variable']};
    }
    if (text.trim() !== '') prev = text.trim().slice(-1) === ':' && text.trim() !== '::' ? ':' : text.trim().slice(-1);
    return t;
  });
}

/** Inline code, colored as Wvlet inside a HighlightInlineCode block */
export default function CodeInlineWrapper(props: Props): ReactNode {
  const highlight = useInlineHighlight();
  // One theme serves both color modes: its colors are CSS variables (see docusaurus.config.ts)
  const theme = (useDocusaurusContext().siteConfig.themeConfig.prism as {theme: PrismTheme}).theme;
  const text = React.Children.toArray(props.children).join('');
  if (!highlight || text === '') return <CodeInline {...props} />;
  return (
    <Highlight code={text} language="wvlet" theme={theme}>
      {({tokens, getTokenProps}) => (
        <code {...props} className={`${props.className ?? ''} wv-code-inline`.trim()}>
          {tokens.map((line, i) => (
            <React.Fragment key={i}>
              {refine(line).map((token, j) => (
                <span key={j} {...getTokenProps({token})} />
              ))}
            </React.Fragment>
          ))}
        </code>
      )}
    </Highlight>
  );
}
