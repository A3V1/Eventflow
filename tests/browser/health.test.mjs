import assert from 'node:assert/strict';
import { readdir } from 'node:fs/promises';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { chromium } from 'playwright-core';

// Mount the static build at a project subpath. No request should leave this fixture.
test('Pages can locate and replay a webhook failure without a backend', async (t) => {
  const site = new URL('../../_site/', import.meta.url);
  const files = new Set(await readdir(site));
  const base = 'https://example.test/Eventflow/';
  const browser = await chromium.launch({ channel: 'chrome', headless: true });
  t.after(() => browser.close());
  const page = await browser.newPage({ serviceWorkers: 'block' });
  page.setDefaultTimeout(8000);
  const errors = [];
  page.on('pageerror', (error) => errors.push(error.message));
  page.on('console', (message) => {
    if (message.type() === 'error') errors.push(message.text());
  });
  await page.route('**/*', (route) => {
    const request = route.request();
    const url = request.url();
    const file = url.slice(base.length) || 'index.html';
    if (!url.startsWith(base) || request.method() !== 'GET' || !files.has(file)) {
      errors.push('Unexpected request to ' + url);
      return route.abort();
    }
    return route.fulfill({ path: fileURLToPath(new URL(file, site)) });
  });

  await page.goto(base);
  await page.getByRole('link', { name: 'Explore live demo' }).click();
  await page.getByRole('link', { name: 'Webhook health' }).click();
  await page.waitForSelector('#healthData');
  assert.equal(await page.isVisible('#api'), false);
  assert.equal(await page.textContent('#healthRate'), '—');
  await page.click('#seedHealth');
  await page.waitForSelector('#inspectFailures');
  assert.equal(await page.textContent('#healthRate'), '99.2%');
  assert.equal(await page.locator('#healthChart button').count(), 24);
  await page.locator('#healthChart button').last().focus();
  assert.match(await page.textContent('#healthDetail'), /delivered/);

  await page.setViewportSize({ width: 375, height: 800 });
  assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
  await page.click('#inspectFailures');
  await page.waitForSelector('.replay:visible');
  assert.equal(await page.locator('.delivery').count(), 1);
  await page.click('.findEvent');
  await page.waitForSelector('#counts:has-text("1 delivered")');
  await page.click('.replay:visible');
  await page.waitForSelector('#counts:has-text("2 delivered")');
  assert.deepEqual(await page.locator('.result small').allTextContents(), ['1 attempt', '2 attempts']);
  assert.equal(await page.isVisible('#inspectFailures'), false);
  assert.equal(await page.textContent('#healthOutcomes'), '121 delivered · 1 failed');
  await page.click('#theme');
  await page.reload();
  await page.waitForSelector('#healthData');
  assert.equal(await page.textContent('#healthRate'), '—');
  assert.equal(await page.getAttribute('html', 'data-theme'), 'light');
  assert.deepEqual(errors, []);
});
