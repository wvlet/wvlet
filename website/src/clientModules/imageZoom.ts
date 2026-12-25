/**
 * Opens a page image at full size over the page when a reader clicks it, if the page shows it
 * smaller than its natural width. A click anywhere or Esc closes it.
 */
import ExecutionEnvironment from '@docusaurus/ExecutionEnvironment';

function zoomable(target: EventTarget | null): HTMLImageElement | null {
  if (!(target instanceof HTMLImageElement)) return null;
  if (!target.closest('.markdown') || target.closest('a')) return null;
  return target.naturalWidth > target.clientWidth + 1 ? target : null;
}

function open(img: HTMLImageElement): void {
  const overlay = document.createElement('div');
  overlay.className = 'wv-image-zoom';
  overlay.setAttribute('role', 'dialog');
  overlay.setAttribute('aria-label', img.alt);
  const big = document.createElement('img');
  big.src = img.currentSrc || img.src;
  big.alt = img.alt;
  overlay.appendChild(big);
  const close = () => {
    overlay.remove();
    document.removeEventListener('keydown', onKey);
  };
  const onKey = (e: KeyboardEvent) => {
    if (e.key === 'Escape') close();
  };
  overlay.addEventListener('click', close);
  document.addEventListener('keydown', onKey);
  document.body.appendChild(overlay);
}

if (ExecutionEnvironment.canUseDOM) {
  document.addEventListener('click', (e) => {
    const img = zoomable(e.target);
    if (img) open(img);
  });
  document.addEventListener('mouseover', (e) => {
    const img = zoomable(e.target);
    if (img) img.style.cursor = 'zoom-in';
  });
}
