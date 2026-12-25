import { copyFile, mkdir, readFile, writeFile } from 'node:fs/promises';

const source = 'internal/flow/console/';
await mkdir('_site', { recursive: true });
for (const name of ['dashboard.js', 'dashboard.css', 'mark.svg', 'theme.js', 'workspace.css']) {
  await copyFile(source + name, '_site/' + name);
}
for (const name of ['index.html', 'home.js', 'home.css', 'demo.js'])
  await copyFile('pages/' + name, '_site/' + name);
const html = (await readFile(source + 'index.html', 'utf8'))
  .replaceAll('="/', '="./')
  .replace(
    '<title>',
    `<meta http-equiv="Content-Security-Policy" content="default-src 'self'; connect-src 'none'; base-uri 'none'; form-action 'none'">
    <script defer src="./demo.js"></script>
    <title>Browser demo · `,
  )
  .replaceAll('Connection settings', 'Reset simulation')
  .replace('data-icon="settings"', 'data-icon="refresh"')
  .replaceAll('./developers#', './developers.html#')
  .replace('Self-hosted', 'Browser demo')
  .replace('href="#overview" id="home"', 'href="./" id="home"');
await writeFile('_site/demo.html', html);

for (const name of ['app.js', 'app.css']) await copyFile('internal/flow/developer/' + name, '_site/' + name);
await copyFile('pages/developer-demo.js', '_site/developer-demo.js');
const developer = (await readFile('internal/flow/developer/index.html', 'utf8'))
  .replaceAll('href="/"', 'href="./demo.html"')
  .replaceAll('/developers/app.', './app.')
  .replaceAll('="/', '="./')
  .replace(
    '<title>',
    `<meta http-equiv="Content-Security-Policy" content="default-src 'self'; connect-src 'none'; base-uri 'none'; form-action 'none'"><script defer src="./developer-demo.js"></script><title>`,
  )
  .replace(
    /<p>Run requests.*?<\/p>/,
    '<p>Browser sandbox · Example keys only. No network requests. Reloading clears this playground. <a class="jump" href="#history">Try delivery history ↓</a></p>',
  )
  .replace('<section class="auth" id="credentials">', '<section hidden>')
  .replace('<option value="system">System events</option>', '');
await writeFile('_site/developers.html', developer);
