/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// Regenerates LICENSE from the production dependencies, in the format of `yarn licenses generate-disclaimer`.
// Usage: pnpm generate-license (reads `pnpm licenses list --prod --json` from stdin)
//
// 1. Collect the license and NOTICE text of each production package.
// 2. Group packages with identical text, so each text is written once.
// 3. Write one LICENSE section per group.
//
// `--prod` lists more packages than the Vite bundle contains. This is deliberate: extra entries err on the safe side.

import { existsSync, readFileSync, readdirSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const webDir = join(dirname(fileURLToPath(import.meta.url)), '..');

const LICENSE_FILE = /^(licen[cs]e|copying)([-.].*)?$/i;
const NOTICE_FILE = /^notice(\..*)?$/i;
const README_FILE = /^readme(\..*)?$/i;

// "## License", or "License" underlined with --- or ===
const LICENSE_HEADING = String.raw`(?:#{1,6} *licen[cs]e\b.*|licen[cs]e\n[-=]+)`;
// The next heading, link definition or HTML comment, or the end of the README
const SECTION_END = String.raw`(?=^#{1,6} |^.+\n[-=]{3,}$|^\[[^\]]+\]: |^<!--|(?![\s\S]))`;
const README_LICENSE_SECTION = new RegExp(`^${LICENSE_HEADING}\\n([\\s\\S]*?)${SECTION_END}`, 'im');

// Notices that the package files do not contain, keyed by package name
const EXTRA_NOTICES = {
  // The bundled fonts are Roboto 2.137 per their name table (Roboto 3 and later are under OFL-1.1)
  '@fontsource/roboto':
    'The Roboto font files are Copyright 2011 Google Inc. and licensed under the Apache License, Version 2.0.',
};

// Added when an MIT package includes no permission notice
const MIT_PERMISSION_NOTICE = `Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.`;

function read(path) {
  return readFileSync(path, 'utf8').replace(/\r\n?/g, '\n').trim();
}

function matchingFiles(dir, pattern) {
  return readdirSync(dir).filter((f) => pattern.test(f)).sort();
}

// Reads the first file in dir whose name matches pattern
function readFirst(dir, pattern) {
  const file = matchingFiles(dir, pattern)[0];
  return file && read(join(dir, file));
}

// Reads all files in dir whose names match pattern, e.g. both LICENSE-APACHE and LICENSE-MIT
function readAll(dir, pattern) {
  return matchingFiles(dir, pattern).map((f) => read(join(dir, f))).join('\n\n');
}

function repositoryUrl(repository) {
  const url = typeof repository === 'string' ? repository : repository?.url;
  if (url && /^(github:)?[\w.-]+\/[\w.-]+$/.test(url)) {
    return `https://github.com/${url.replace(/^github:/, '')}`;
  }
  return url;
}

// Text under the "License" heading of the README, with HTML entities such as &lt;email&gt; decoded
function readmeLicenseSection(dir) {
  const match = readFirst(dir, README_FILE)?.match(README_LICENSE_SECTION);
  const section = match?.[1].trim();
  return section ? section.replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&amp;/g, '&') : undefined;
}

// Author name without email or URL, e.g. "Jane <jane@example.com> (https://example.com)" -> "Jane"
function authorName(author) {
  const name = typeof author === 'string' ? author : author?.name;
  return name?.replace(/\s*[<(].*$/, '');
}

// License and NOTICE text of the package in dir, falling back to the README when it has no license file
function attributionText(dir, manifest, declaredLicense) {
  let text = readAll(dir, LICENSE_FILE);
  if (text) {
    // licenses/ holds texts of embedded third-party code that the main license refers to (e.g. d3 in echarts)
    const embeddedDir = join(dir, 'licenses');
    if (existsSync(embeddedDir)) {
      for (const file of readdirSync(embeddedDir).sort()) {
        text += `\n\nlicenses/${file}:\n\n${read(join(embeddedDir, file))}`;
      }
    }
  } else {
    const section = readmeLicenseSection(dir);
    text = section
      ? `${declaredLicense} (from the package README)\n\n${section}`
      : `${declaredLicense} (the package does not include a license file)`;
    if (declaredLicense === 'MIT' && !text.includes('Permission is hereby granted')) {
      // Keep the copyright line of the README, or else name the package author
      const author = authorName(manifest.author);
      if (author && !/copyright|©/i.test(text)) {
        text += `\n\nCopyright (c) ${author}`;
      }
      text += `\n\n${MIT_PERMISSION_NOTICE}`;
    }
  }
  const notice = readFirst(dir, NOTICE_FILE);
  if (notice) {
    text += `\n\nNOTICE\n\n${notice}`;
  }
  if (EXTRA_NOTICES[manifest.name]) {
    text += `\n\n${EXTRA_NOTICES[manifest.name]}`;
  }
  return text;
}

// 1. Collect. The input maps each declared license to its packages: { "MIT": [{ "paths": [...] }, ...] }
const packages = [];
for (const [declaredLicense, list] of Object.entries(JSON.parse(readFileSync(0, 'utf8')))) {
  for (const { paths } of list) {
    for (const dir of paths) {
      const manifest = JSON.parse(read(join(dir, 'package.json')));
      packages.push({
        name: manifest.name,
        url: repositoryUrl(manifest.repository),
        text: attributionText(dir, manifest, declaredLicense),
      });
    }
  }
}
packages.sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));

// 2. Group by text. Within a group, versions of the same package are listed once.
const groups = new Map();
for (const pkg of packages) {
  if (!groups.has(pkg.text)) {
    groups.set(pkg.text, new Map());
  }
  groups.get(pkg.text).set(pkg.name, pkg);
}

// 3. Write
const out = [
  'THE FOLLOWING SETS FORTH ATTRIBUTION NOTICES FOR THIRD PARTY SOFTWARE THAT MAY BE CONTAINED ' +
    'IN PORTIONS OF THE OZONE RECON PRODUCT.',
  '',
];
for (const [text, byName] of groups) {
  const names = [...byName.keys()];
  const urls = [...byName.values()]
    .filter((p) => p.url)
    .map((p) => (byName.size === 1 ? p.url : `${p.url} (${p.name})`));
  const heading = [`The following software may be included in this product: ${names.join(', ')}.`];
  if (urls.length > 0) {
    heading.push(`A copy of the source code may be downloaded from ${urls.join(', ')}.`);
  }
  heading.push('This software contains the following license and notice below:');
  out.push('-----', '', heading.join(' '), '', text, '');
}
writeFileSync(join(webDir, 'LICENSE'), `${out.join('\n')}\n`);
