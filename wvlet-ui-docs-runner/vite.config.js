/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import { defineConfig } from "vite";
import fs from 'fs'
import path from 'path';
import { fileURLToPath } from 'url';
import replace from '@rollup/plugin-replace';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const scalaVersion = fs.readFileSync("../SCALA_VERSION").toString().trim();
const scalaJsTarget = `../target/out/sjs1/scala-${scalaVersion}/wvlet-ui-docs-runner/wvlet-ui-docs-runner-opt`;

// One ES module, wvlet-runner.js, that the docs site serves from static/runner/ and imports on
// the first click of Run (see website/src/theme/CodeBlock)
export default defineConfig({
  build: {
    // Vite's default minifier breaks Scala.js's java.time.Instant; see wvlet-ui-playground
    minify: 'esbuild',
    outDir: '../website/static/runner',
    emptyOutDir: true,
    // An app build, not library mode, which leaves ES output unminified
    rollupOptions: {
      input: path.resolve(__dirname, 'index.js'),
      preserveEntrySignatures: 'strict',
      output: {
        entryFileNames: 'wvlet-runner.js',
        chunkFileNames: '[name]-[hash].js'
      }
    }
  },
  resolve: {
    alias: {
      koffi: path.resolve(__dirname, '../wvlet-ui-playground/koffi-browser-stub.js')
    }
  },
  plugins: [
    replace({
      preventAssignment: true,
      __target__: scalaJsTarget
    })
  ]
});
