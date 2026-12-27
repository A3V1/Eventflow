'use strict';
const $ = (id) => document.getElementById(id);
let generation = 0;
function notice(text, error = false) {
  $('notice').textContent = text;
  $('notice').className = error ? 'error' : '';
}
function action(id, run) {
  const button = typeof id === 'string' ? $(id) : id;
  button.onclick = async () => {
    button.disabled = true;
    try {
      await run();
    } catch (err) {
      if (err.name !== 'AbortError') notice(err.message, true);
    } finally {
      button.disabled = button.id === 'subscribe' && !$('target').value;
    }
  };
}
async function exchange(path, method = 'GET', body) {
  const current = generation;
  const headers = { 'X-API-Key': $('api').value, 'Content-Type': 'application/json' };
  if (path.startsWith('/admin/')) headers['X-Admin-Key'] = $('admin').value;
  const response = window.demoRequest
    ? window.demoRequest(path, method, body)
    : await fetch(path, { method, headers, body: JSON.stringify(body), redirect: 'error' });
  const data = await response.json();
  if (current !== generation) throw new DOMException('Project changed', 'AbortError');
  if (!response.ok) throw Error(response.status + ' · ' + data.error);
  return { response, data };
}
async function request(path, method = 'GET', body) {
  const { response, data } = await exchange(path, method, body);
  notice(method + ' ' + path + ' · ' + response.status);
  if (data.secret || data.key) {
    $('secret').querySelector('pre').textContent = data.secret || data.key;
    $('secret').hidden = false;
    $('secret').scrollIntoView({ block: 'nearest' });
    delete data.key;
    delete data.secret;
  }
  $('output').textContent = JSON.stringify(data, null, 2);
  return data;
}
function dismiss() {
  $('secret').hidden = true;
  $('secret').querySelector('pre').textContent = '';
}
$('hide').onclick = dismiss;
function clear() {
  generation++;
  healthVersion++;
  healthLoaded = false;
  $('healthData').hidden = true;
  $('healthChart').replaceChildren();
  $('healthWindow').textContent = 'Hourly outcomes across all destinations';
  $('healthMessage').hidden = false;
  $('healthMessage').textContent = 'Load the project to monitor its webhooks.';
  dismiss();
  historyVersion++;
  cursors = [''];
  $('filters').reset();
  $('deliveryTarget').replaceChildren(new Option('All destinations', ''));
  $('pager').hidden = true;
  $('historyMessage').textContent = 'Load the project to see its deliveries.';
  for (const id of ['keys', 'subscriptions', 'deliveries', 'target', 'output', 'counts'])
    $(id).replaceChildren();
  $('subscribe').disabled = true;
  notice('Credentials changed. Load the project to refresh.');
}
$('api').oninput = $('admin').oninput = clear;
function example() {
  $('body').value = JSON.stringify(
    [{ id: crypto.randomUUID(), type: 'cart.created', entity_id: 'cart-42', data: { items: 2 } }],
    null,
    2,
  );
}
example();
$('sample').onclick = example;
$('source').onchange = () =>
  ($('type').value = $('source').value === 'app' ? 'cart.created' : 'order.confirmed');
async function list(resource) {
  const path = '/admin/' + resource;
  const items = await request(path);
  $(resource).replaceChildren();
  if (resource === 'subscriptions') {
    // Keep former destinations searchable after a configuration change.
    const names = new Set([
      ...Array.from($('target').options, (o) => o.value),
      ...items.map((s) => s.target),
    ]);
    const select = $('deliveryTarget');
    const selected = select.value;
    select.replaceChildren(
      new Option('All destinations', ''),
      ...[...names]
        .filter(Boolean)
        .sort()
        .map((name) => new Option(name, name)),
    );
    if (names.has(selected)) select.value = selected;
  }
  if (!items.length) $(resource).textContent = 'No ' + resource + ' yet.';
  for (const item of items) {
    const row = document.createElement('div');
    row.className = 'row';
    const label = document.createElement('span');
    label.textContent =
      (item.name || item.source + ' / ' + item.type + ' → ' + item.target) +
      (item.revoked_at || item.disabled_at ? ' · inactive' : '');
    row.append(label);
    if (!item.revoked_at && !item.disabled_at) {
      const button = document.createElement('button');
      button.textContent = item.name ? 'Revoke' : 'Disable';
      action(button, async () => {
        await request(path + '/' + item.id, 'DELETE');
        await list(resource);
        if (resource === 'subscriptions') await Promise.all([loadHistory(), loadHealth()]);
      });
      row.append(button);
    }
    $(resource).append(row);
  }
}
action('refresh', async () => {
  const names = await request('/admin/targets');
  $('target').replaceChildren(...names.map((name) => new Option(name, name)));
  if (!names.length) $('target').add(new Option('Configure WEBHOOK_TARGETS first', ''));
  $('subscribe').disabled = !names.length;
  for (const resource of ['keys', 'subscriptions']) await list(resource);
  notice('Project loaded.');
  await Promise.all([loadHistory(), loadHealth()]);
  if (location.hash === '#history' || location.hash === '#health') $(location.hash.slice(1)).scrollIntoView();
});
action('issue', async () => {
  await request('/admin/keys', 'POST', { name: $('name').value });
  await list('keys');
});
action('subscribe', async () => {
  await request('/admin/subscriptions', 'POST', {
    source: $('source').value,
    type: $('type').value,
    target: $('target').value,
  });
  await list('subscriptions');
});
action('send', async () => {
  const events = JSON.parse($('body').value);
  await request('/events', 'POST', events);
  $('event').value = events[0].id;
  if (window.demoRequest) await loadHealth();
});
action('lookup', () => {
  if (!/^[0-9a-f-]{36}$/.test($('event').value)) throw Error('Enter an event UUID');
  return request('/events/' + $('event').value);
});

let healthVersion = 0;
let healthLoaded = false;

async function loadHealth() {
  const version = ++healthVersion;
  try {
    const { data } = await exchange('/admin/webhooks/health');
    if (version !== healthVersion) return;
    renderHealth(data);
    healthLoaded = true;
    $('healthData').hidden = false;
    $('healthMessage').hidden = true;
    $('healthWindow').textContent =
      (window.demoRequest ? 'Simulated · ' : '') +
      '24 hours · Updated ' +
      new Date().toLocaleTimeString(undefined, { hour: 'numeric', minute: '2-digit' });
  } catch (error) {
    if (version !== healthVersion) return;
    $('healthData').hidden = true;
    $('healthMessage').hidden = false;
    $('healthMessage').textContent = 'Health unavailable. ' + error.message;
  }
}

function renderHealth({ queue, hours }) {
  const sum = (key) => hours.reduce((total, h) => total + h[key], 0);
  const delivered = sum('delivered'),
    failed = sum('failed'),
    timed = sum('timed');
  const completed = delivered + failed;
  $('healthRate').textContent = completed ? ((100 * delivered) / completed).toFixed(1) + '%' : '—';
  $('healthOutcomes').textContent = delivered + ' delivered · ' + failed + ' failed';
  $('healthLatency').textContent = timed ? (sum('duration_us') / 1000 / timed).toFixed(1) + ' ms' : '—';
  $('healthSamples').textContent = timed + (timed === 1 ? ' HTTP attempt' : ' HTTP attempts');
  $('healthRetries').textContent = sum('retries');
  $('healthPending').textContent = queue.pending;
  $('healthDue').textContent = queue.overdue_seconds
    ? 'Oldest ' + queue.overdue_seconds + 's overdue'
    : 'None overdue';
  const problems = [];
  if (queue.failed)
    problems.push(queue.failed + (queue.failed === 1 ? ' delivery needs replay' : ' deliveries need replay'));
  if (queue.overdue_seconds > 30) problems.push('Queue overdue by ' + queue.overdue_seconds + 's');
  $('healthBanner').classList.toggle('attention', Boolean(problems.length));
  $('healthSummary').textContent =
    problems.join(' · ') ||
    (completed || queue.pending ? 'No open failures or stalled deliveries' : 'No recent webhook activity');
  $('inspectFailures').hidden = !queue.failed;
  const peak = Math.max(1, ...hours.map((h) => h.delivered + h.failed + h.retries));
  const label = (h) =>
    new Date(h.bucket).toLocaleString(undefined, {
      day: 'numeric',
      month: 'short',
      hour: 'numeric',
      minute: '2-digit',
    });
  $('healthStart').textContent = label(hours[0]);
  $('healthDetail').textContent = 'Select an hour for details';
  const svgNS = 'http://www.w3.org/2000/svg';
  $('healthChart').replaceChildren(
    ...hours.map((h) => {
      const bar = document.createElement('button');
      const detail =
        label(h) + ' · ' + h.delivered + ' delivered · ' + h.failed + ' failed · ' + h.retries + ' retries';
      bar.setAttribute('aria-label', detail);
      bar.onpointerenter = bar.onfocus = bar.onclick = () => ($('healthDetail').textContent = detail);
      const svg = document.createElementNS(svgNS, 'svg');
      svg.setAttribute('viewBox', '0 0 20 104');
      svg.setAttribute('preserveAspectRatio', 'none');
      let y = 104;
      for (const key of ['delivered', 'failed', 'retries']) {
        if (!h[key]) continue;
        const height = Math.max(2, (100 * h[key]) / peak);
        y -= height;
        const rect = document.createElementNS(svgNS, 'rect');
        rect.setAttribute('width', '20');
        rect.setAttribute('y', y);
        rect.setAttribute('height', height);
        rect.classList.add(key);
        svg.append(rect);
      }
      bar.append(svg);
      return bar;
    }),
  );
}

$('refreshHealth').onclick = loadHealth;
$('inspectFailures').onclick = () => {
  $('filters').reset();
  $('deliveryStatus').value = 'failed';
  $('history').scrollIntoView();
  loadHistory();
};
setInterval(() => {
  if (!healthLoaded || document.hidden || window.demoRequest) return;
  const bounds = $('health').getBoundingClientRect();
  if (bounds.bottom > 0 && bounds.top < innerHeight) loadHealth();
}, 30000);

let historyVersion = 0;
let cursors = [''];
let nextCursor = '';
let appliedQuery = '';

function deliveryRow(item) {
  const row = $('deliveryRow').content.firstElementChild.cloneNode(true);
  const state = row.querySelector('.state');
  state.dataset.status = item.status;
  state.textContent = item.status;
  row.querySelector('strong').textContent = item.target;
  const time = row.querySelector('time');
  time.dateTime = item.created_at;
  time.textContent = new Date(item.created_at).toLocaleString(undefined, {
    dateStyle: 'medium',
    timeStyle: 'short',
  });
  const find = row.querySelector('.findEvent');
  find.textContent = item.event_id;
  find.onclick = () => {
    $('filters').reset();
    $('deliveryEvent').value = item.event_id;
    loadHistory();
  };
  row.querySelector('.result span').textContent = item.last_result || 'Awaiting response';
  row.querySelector('.result small').textContent =
    item.attempts + (item.attempts === 1 ? ' attempt' : ' attempts');
  if (item.status === 'failed' && item.active !== false) {
    const replay = row.querySelector('.replay');
    replay.hidden = false;
    replay.setAttribute('aria-label', 'Replay ' + item.target + ' for ' + item.event_id);
    replay.onclick = async () => {
      replay.disabled = true;
      const version = historyVersion;
      try {
        await exchange('/admin/deliveries/' + item.id + '/replay', 'POST');
        if (version === historyVersion) {
          loadHealth();
          await loadHistory(cursors, 'Replay requested for ' + item.target + '. ');
        }
      } catch (error) {
        if (version === historyVersion) $('historyMessage').textContent = error.message;
        replay.disabled = false;
      }
    };
  }
  return row;
}

async function loadHistory(pages = [''], message = '') {
  const version = ++historyVersion;
  const params = new URLSearchParams();
  for (const [name, value] of new FormData($('filters'))) {
    if (value.trim()) params.set(name, value.trim());
  }
  const event = params.get('event_id');
  if (event) params.set('event_id', event.toLowerCase());
  const query = params.toString();
  if (query !== appliedQuery) pages = [''];
  params.set('limit', '10');
  if (pages.at(-1)) params.set('cursor', pages.at(-1));
  $('pager').hidden = true;
  $('deliveries').replaceChildren();
  $('historyMessage').textContent = 'Loading deliveries…';
  try {
    if (event && !/^[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}$/i.test(event))
      throw Error('Enter the full event UUID or clear the event ID field.');
    const { response, data } = await exchange('/admin/deliveries?' + params);
    if (version !== historyVersion) return;
    appliedQuery = query;
    cursors = pages;
    nextCursor = response.headers.get('X-Next-Cursor');
    $('newer').disabled = pages.length === 1;
    $('older').disabled = !nextCursor;
    $('pager').hidden = pages.length === 1 && !data.length;
    $('deliveries').replaceChildren(...data.map(deliveryRow));
    const totals = new Map();
    for (const { status } of data) totals.set(status, (totals.get(status) || 0) + 1);
    $('counts').textContent = [
      'Page ' + pages.length,
      ...Array.from(totals, ([status, n]) => n + ' ' + status),
    ].join(' · ');
    const empty =
      pages.length > 1
        ? 'No more matches. Return to a newer page.'
        : query
          ? 'No deliveries match these filters.'
          : 'No deliveries yet. Subscribe to an event and send an example.';
    $('historyMessage').textContent =
      message + (data.length ? 'Select an event ID to see all its destinations.' : empty);
  } catch (error) {
    if (version === historyVersion) $('historyMessage').textContent = message + error.message;
  }
}

$('filters').onsubmit = (event) => {
  event.preventDefault();
  loadHistory();
};
$('deliveryStatus').onchange = $('deliveryTarget').onchange = () => loadHistory();
$('resetFilters').onclick = () => {
  $('filters').reset();
  loadHistory();
};
function changePage(pages) {
  $('history').scrollIntoView();
  loadHistory(pages);
}
$('newer').onclick = () => changePage(cursors.slice(0, -1));
$('older').onclick = () => changePage([...cursors, nextCursor]);
$('reload').onclick = () => Promise.all([loadHistory(), loadHealth()]);
if (window.seedHistory) {
  $('seedHealth').hidden = false;
  $('seedHealth').onclick = () => $('seedHistory').click();
  $('tryHistory').hidden = false;
  $('seedHistory').onclick = () => {
    window.seedHistory();
    $('seedHealth').hidden = true;
    loadHealth();
    $('tryHistory').hidden = true;
    $('filters').reset();
    loadHistory([''], 'Sample loaded. Select Failed to find the older delivery. ');
  };
}

action('copySecret', () =>
  navigator.clipboard
    .writeText($('secret').querySelector('pre').textContent)
    .then(() => notice('Secret copied.')),
);
action('copyResponse', () =>
  navigator.clipboard.writeText($('output').textContent).then(() => notice('Response copied.')),
);
if (window.demoRequest) $('refresh').click();
