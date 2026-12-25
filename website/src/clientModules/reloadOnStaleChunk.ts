/**
 * Reloads the page once when a component shows "Loading chunk N failed". A page cached from before
 * a deploy asks for chunk hashes that the new deploy no longer serves. Docusaurus reloads for that
 * during client-side navigation, but Mermaid catches the error and prints it in place of the
 * diagram. Failed prefetches of other pages show nothing, so they don't reload. The sessionStorage
 * guard leaves the message up when a reload doesn't fix it.
 */
import ExecutionEnvironment from '@docusaurus/ExecutionEnvironment';

const reloadKey = 'wv-stale-chunk-reload';
const chunkError = /Loading (CSS )?chunk \S+ failed/;

function reloadOnce(): void {
  try {
    if (sessionStorage.getItem(reloadKey) === location.pathname) return;
    sessionStorage.setItem(reloadKey, location.pathname);
  } catch {
    return;
  }
  location.reload();
}

function watchForChunkError(): void {
  if (chunkError.test(document.body.innerText)) return reloadOnce();
  const observer = new MutationObserver(() => {
    if (chunkError.test(document.body.innerText)) {
      observer.disconnect();
      reloadOnce();
    }
  });
  observer.observe(document.body, {childList: true, subtree: true, characterData: true});
  setTimeout(() => observer.disconnect(), 5000);
}

if (ExecutionEnvironment.canUseDOM) {
  window.addEventListener(
    'error',
    (event) => {
      const target = event.target;
      if (target instanceof HTMLScriptElement && target.src.includes('/assets/js/')) {
        watchForChunkError();
      }
    },
    true,
  );
}
