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

import { existsSync, readFileSync, readdirSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const webDir = join(dirname(fileURLToPath(import.meta.url)), '..');

function read(path) {
  return readFileSync(path, 'utf8').replace(/\r\n?/g, '\n').trim();
}

function readText(dir, pattern) {
  const file = readdirSync(dir).filter((f) => pattern.test(f)).sort()[0];
  return file && read(join(dir, file));
}

function repositoryUrl(repository) {
  const url = typeof repository === 'string' ? repository : repository?.url;
  if (url && /^(github:)?[\w.-]+\/[\w.-]+$/.test(url)) {
    return `https://github.com/${url.replace(/^github:/, '')}`;
  }
  return url;
}

const packages = [];
for (const [license, list] of Object.entries(JSON.parse(readFileSync(0, 'utf8')))) {
  for (const { paths } of list) {
    for (const dir of paths) {
      const manifest = JSON.parse(readFileSync(join(dir, 'package.json'), 'utf8'));
      let licenseText = readText(dir, /^(licen[cs]e|copying)([-.].*)?$/i);
      // licenses/ holds texts of embedded third-party code that the main license refers to (e.g. d3 in echarts)
      const extraDir = join(dir, 'licenses');
      if (licenseText && existsSync(extraDir)) {
        for (const file of readdirSync(extraDir).sort()) {
          licenseText += `\n\nlicenses/${file}:\n\n${read(join(extraDir, file))}`;
        }
      }
      const noticeText = readText(dir, /^notice(\..*)?$/i);
      let key = licenseText || `${license} (the package does not include a license file)`;
      if (noticeText) {
        key += `\n\nNOTICE\n\n${noticeText}`;
      }
      packages.push({ name: manifest.name, url: repositoryUrl(manifest.repository), key });
    }
  }
}
packages.sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));

const groups = new Map();
for (const pkg of packages) {
  if (!groups.has(pkg.key)) {
    groups.set(pkg.key, new Map());
  }
  groups.get(pkg.key).set(pkg.name, pkg);
}

const productName = JSON.parse(readFileSync(join(webDir, 'package.json'), 'utf8')).name;
const out = [
  'THE FOLLOWING SETS FORTH ATTRIBUTION NOTICES FOR THIRD PARTY SOFTWARE THAT MAY BE CONTAINED ' +
    `IN PORTIONS OF THE ${productName.toUpperCase().replace(/-/g, ' ')} PRODUCT.`,
  '',
];
for (const [key, byName] of groups) {
  const names = [...byName.keys()];
  const urls = [...byName.values()]
    .filter((p) => p.url)
    .map((p) => (byName.size === 1 ? p.url : `${p.url} (${p.name})`));
  const heading = [`The following software may be included in this product: ${names.join(', ')}.`];
  if (urls.length > 0) {
    heading.push(`A copy of the source code may be downloaded from ${urls.join(', ')}.`);
  }
  heading.push('This software contains the following license and notice below:');
  out.push('-----', '', heading.join(' '), '', key, '');
}
writeFileSync(join(webDir, 'LICENSE'), `${out.join('\n')}\n`);
