import {copyFile, mkdir, readFile, writeFile} from 'node:fs/promises';

const source = 'internal/flow/console/';
await mkdir('_site', {recursive: true});
for (const name of ['dashboard.js', 'dashboard.css', 'mark.svg']) {
  await copyFile(source + name, '_site/' + name);
}
await copyFile('pages/demo.js', '_site/demo.js');
const html = (await readFile(source + 'index.html', 'utf8'))
  .replaceAll('="/', '="./')
  .replace('<title>', `<meta http-equiv="Content-Security-Policy" content="default-src 'self'; connect-src 'none'; base-uri 'none'; form-action 'none'">
    <script defer src="./demo.js"></script>
    <title>Browser demo · `)
  .replaceAll('Connection settings', 'Reset simulation')
  .replace('data-icon="settings"', 'data-icon="refresh"')
  .replace('<main class="wrap">', `<main class="wrap">
      <p class="banner"><strong>Browser simulation</strong> · Orders stay in this tab. Reload to reset.
        <a class="text" href="https://github.com/A3V1/Eventflow">View source ↗</a></p>`);
await writeFile('_site/index.html', html);
