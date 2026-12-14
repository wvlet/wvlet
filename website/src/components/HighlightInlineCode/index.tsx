import React, {createContext, useContext, type ReactNode} from 'react';

const InlineHighlightContext = createContext(false);

/** Whether inline code here should be colored as Wvlet (see src/theme/CodeInline) */
export function useInlineHighlight(): boolean {
  return useContext(InlineHighlightContext);
}

/**
 * Colors the inline code spans of its children as Wvlet, for reference pages whose tables and
 * lists are mostly code, such as the syntax cheat sheet and the stdlib reference.
 */
export default function HighlightInlineCode({
  className,
  children,
}: {
  className?: string;
  children: ReactNode;
}): ReactNode {
  return (
    <InlineHighlightContext.Provider value={true}>
      {className ? <div className={className}>{children}</div> : children}
    </InlineHighlightContext.Provider>
  );
}
