import {useEffect} from 'react';
import {useHistory, useLocation} from '@docusaurus/router';
import useBaseUrl from '@docusaurus/useBaseUrl';

/**
 * Sends a link to a section that moved off this page, such as /docs/syntax/#for-loops, to the
 * same section on the page it moved to.
 */
export default function MovedAnchors({to}: {to: string}): null {
  const location = useLocation();
  const history = useHistory();
  const target = useBaseUrl(to);
  useEffect(() => {
    const id = decodeURIComponent(location.hash.slice(1));
    if (id && !document.getElementById(id)) {
      history.replace(`${target}${location.hash}`);
    }
  }, [location.hash, target]);
  return null;
}
