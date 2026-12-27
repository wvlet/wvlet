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
 * method call, a name after a single `:` is a type, and a leading name before a single `:` is the
 * function of a signature (`length: int`), so color them that way.
 */
function refine(line: Token[]): Token[] {
  const isName = (t: Token) =>
    (t.types.includes('plain') || t.types.length === 0) &&
    /^[A-Za-z_][A-Za-z0-9_]*$/.test(t.content.trim());
  const isColon = (t?: Token) => t !== undefined && t.content.trim() === ':';
  const solid = line.filter((t) => t.content.trim() !== '');
  let prev = '';
  return line.map((token) => {
    const text = token.content.trim();
    let t = token;
    if (isName(token)) {
      const k = solid.indexOf(token);
      if (prev === '.') t = {...token, types: ['function']};
      else if (prev === ':') t = {...token, types: ['variable']};
      else if (k === 0 && isColon(solid[1])) t = {...token, types: ['function']};
    }
    if (text !== '') prev = text.slice(-1) === ':' && text !== '::' ? ':' : text.slice(-1);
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
