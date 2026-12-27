// The module the docs site imports on a reader's first click of Run or into an example's code
import { runWvlet, mountEditor as mountScalaEditor } from '__target__/main.js'
// uni-ui's component styles (copied from the uni jar by sbt-uni after each compile). Besides .uni-*
// classes it sets --uni-* variables and color-scheme on :root, following data-theme as the site does.
import uniUiCss from './target/uni-ui.css?inline'

let styled = false

/** Mount the playground's editor into an element; see DocsRunner.mountEditor */
function mountEditor(element, text, options) {
  if (!styled) {
    const style = document.createElement('style')
    style.dataset.wvletRunner = 'uni-ui'
    style.textContent = uniUiCss
    document.head.appendChild(style)
    styled = true
  }
  return mountScalaEditor(element, text, options)
}

export { runWvlet, mountEditor }
