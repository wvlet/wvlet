import {useEffect} from 'react';
import {useHistory, useLocation} from '@docusaurus/router';
import useBaseUrl from '@docusaurus/useBaseUrl';

/**
 * Sends a link to a section that moved off this page, such as /docs/syntax/query-syntax#group-by,
 * to the page it moved to. `anchors` maps an old section id to its new location
 * ("/docs/syntax/aggregation" or "/docs/syntax/aggregation#refer-to-grouping-keys"); an id that
 * is not in the map goes to the same id on `to`.
 */
export default function MovedAnchors({
  to,
  anchors = {},
}: {
  to: string;
  anchors?: Record<string, string>;
}): null {
  const location = useLocation();
  const history = useHistory();
  const base = useBaseUrl('/');
  useEffect(() => {
    const id = decodeURIComponent(location.hash.slice(1));
    if (!id || document.getElementById(id)) return;
    const moved = anchors[id];
    const target = moved ? (moved.includes('#') ? moved : `${moved}#${id}`) : `${to}#${id}`;
    // A target on this page whose id is missing would redirect forever
    const [path, targetId] = target.split('#');
    const samePage =
      base.replace(/\/$/, '') + path.replace(/\/$/, '') === location.pathname.replace(/\/$/, '');
    if (samePage && (!targetId || targetId === id)) return;
    history.replace(base.replace(/\/$/, '') + target);
    // `anchors` is left out: pages pass a new object on every render, and rerunning the redirect
    // while the target page loads restarts the navigation forever
  }, [location.hash, location.pathname, to, base]);
  return null;
}
