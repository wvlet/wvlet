import {useEffect} from 'react';
import {useHistory, useLocation} from '@docusaurus/router';
import useBaseUrl from '@docusaurus/useBaseUrl';

/**
 * Sends a link to a section that moved off this page, such as /docs/syntax/#for-loops, to the
 * same section on the page it moved to. `map` sends listed anchors to their own page and anchor
 * (a path, with an optional #anchor); `to` sends every other missing anchor to that page.
 */
export default function MovedAnchors({
  to,
  map,
}: {
  to?: string;
  map?: Record<string, string>;
}): null {
  const location = useLocation();
  const history = useHistory();
  const base = useBaseUrl('/');
  useEffect(() => {
    const id = decodeURIComponent(location.hash.slice(1));
    if (!id || document.getElementById(id)) return;
    const withBase = (path: string) => `${base}${path.replace(/^\//, '')}`;
    const mapped = map && Object.prototype.hasOwnProperty.call(map, id) ? map[id] : undefined;
    if (mapped) {
      history.replace(mapped.includes('#') ? withBase(mapped) : `${withBase(mapped)}${location.hash}`);
    } else if (to) {
      history.replace(`${withBase(to)}${location.hash}`);
    }
    // map is an object literal in MDX, new on every render; only a new hash needs a redirect.
  }, [location.hash]);
  return null;
}
