'use strict';
const $ = (id) => document.getElementById(id);
const paths = {
  grid: 'M3 3h7v7H3z M14 3h7v7h-7z M3 14h7v7H3z M14 14h7v7h-7z',
  bag: 'M5 7h14l2 14H3L5 7ZM9 9V6a3 3 0 0 1 6 0v3',
  inbox: 'M3 14 6 4h12l3 10v6H3zM3 14h5l2 3h4l2-3h5',
  settings:
    'M10 2h4l.7 2.4 2.1 1.2 2.6-.5 2 3.5-1.8 1.9v3l1.8 1.9-2 3.5-2.6-.5-2.1 1.2L14 22h-4l-.7-2.4-2.1-1.2-2.6.5-2-3.5 1.8-1.9v-3L2.6 8.6l2-3.5 2.6.5 2.1-1.2zM15.5 12a3.5 3.5 0 1 1-7 0 3.5 3.5 0 1 1 7 0',
  plus: 'M12 4v16M4 12h16',
  x: 'M6 6l12 12M6 18 18 6',
  zap: 'M14 2 4 14h7l-1 8 10-12h-7z',
  box: 'm12 2 9 5v10l-9 5-9-5V7zM3 7l9 5 9-5M12 12v10M7.5 4.5l9 5',
  activity: 'M2 12h5l3.5-9 4 18 3-9H22',
  play: 'M6 3v18l14-9z',
  pause: 'M8 5v14M16 5v14',
  arrow: 'M4 12h16m-6-6 6 6-6 6',
  chevron: 'm9 6 6 6-6 6',
  search: 'M17 10a7 7 0 1 1-14 0 7 7 0 1 1 14 0zm-2 5 6 6',
  refresh: 'M20 10a8 8 0 0 0-14-4L3 9m0-6v6h6M4 14a8 8 0 0 0 14 4l3-3m0 6v-6h-6',
  timer: 'M21 12a9 9 0 1 1-18 0 9 9 0 1 1 18 0zM12 7v5l3 2',
  gateway: 'M3 4h18v6H3zM3 14h18v6H3zM6 7h.5M6 17h.5M11 7h7M11 17h7',
  kafka:
    'M11 12a3.5 3.5 0 1 1-7 0 3.5 3.5 0 1 1 7 0zM7.5 8.5v-3M7.5 15.5v3M11 10.5l5-3M11 13.5l5 3M9.5 3.5a2 2 0 1 1-4 0 2 2 0 1 1 4 0zM9.5 20.5a2 2 0 1 1-4 0 2 2 0 1 1 4 0zM20 6.5a2.3 2.3 0 1 1-4.6 0 2.3 2.3 0 1 1 4.6 0zM20 17.5a2.3 2.3 0 1 1-4.6 0 2.3 2.3 0 1 1 4.6 0z',
  card: 'M4 5h16q2 0 2 2v10q0 2-2 2H4q-2 0-2-2V7q0-2 2-2zM2 10h20M6 15h4',
  receipt: 'M5 3h14v19l-3.5-2-3.5 2-3.5-2L5 22zM9 8h6M9 12h6M9 16h3',
  bell: 'M5 10a7 7 0 0 1 14 0c0 4 2 6 2 7H3c0-1 2-3 2-7ZM10 20q2 3 4 0',
  check: 'm5 12 4 4L19 6',
  warning: 'M12 3 2 21h20zM12 9v5m0 3v.2',
  copy: 'M9 9h12v12H9zM15 6V3H3v12h3',
};
const icon = (name) =>
  `<svg class="line" viewBox="0 0 24 24" aria-hidden="true"><path d="${paths[name]}"/></svg>`;
document.querySelectorAll('[data-icon]').forEach((el) => (el.innerHTML = icon(el.dataset.icon)));
const esc = (v) =>
  String(v ?? '')
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
    .replaceAll("'", '&#39;');
const short = (id) => '#' + id.slice(0, 8);
const clock = (time) => new Date(time).toLocaleTimeString('en-GB');
const count = (n) => n.toLocaleString();
const label = (s) => (s ? s[0].toUpperCase() + s.slice(1).replaceAll('_', ' ') : '—');
const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
function render(id, html) {
  const el = $(id);
  if (el && el._html !== html) {
    el.innerHTML = html;
    el._html = html;
  }
}
function empty(symbol, title, description, action = '') {
  return `<div class="empty">${icon(symbol)}<strong>${title}</strong>${description}${action}</div>`;
}
function pill(status) {
  const color =
    { confirmed: 'green', pending: 'orange', refunding: 'blue', cancelled: 'grey', blocked: 'red' }[status] ||
    'grey';
  return `<span class="pill ${color}">${label(status)}</span>`;
}
let key = 'local-demo',
  admin = 'local-admin';
let page = 'overview',
  offset = 0,
  paused = false,
  summary,
  latest,
  history = [],
  failed = [],
  forbidden = false;
let detailID = '',
  polling = false,
  dirty = false,
  pendingSnapshot,
  toastTimer,
  version = 0;
const modal = $('modal');
$('collapse').onclick = () => {
  const collapsed = document.body.classList.toggle('collapsed');
  $('collapse').setAttribute('aria-expanded', String(!collapsed));
};
let samples = [],
  previousCount;
function recordActivity(total) {
  const second = Math.floor(Date.now() / 1000);
  if (previousCount === undefined || total < previousCount) samples = [];
  if (samples.at(-1)?.second !== second) samples.push({ second, count: 0 });
  samples.at(-1).count += Math.max(0, total - (previousCount ?? total));
  previousCount = total;
  samples = samples.filter((sample) => second - sample.second < 300);
  drawChart();
}
let buckets = [];
function drawChart() {
  const range = Number($('range').value);
  const now = Math.floor(Date.now() / 1000);
  const width = range / 60;
  buckets = Array(60).fill(0);
  for (const { second, count } of samples) {
    const index = 59 - Math.floor((now - second) / width);
    if (index >= 0 && index < 60) buckets[index] += count;
  }
  const peak = Math.max(...buckets);
  $('rate').textContent = buckets[59] / width + ' events/s';
  $('peak').textContent = 'Peak ' + peak / width + '/s';
  $('ago').textContent = range === 60 ? '60s ago' : '5m ago';
  $('chart').innerHTML = buckets
    .map((value, i) => {
      const height = peak ? (99 * value) / peak : 0;
      return `<rect x="${i * 15}" y="${119 - height}" width="12" height="${height + 1}" rx="1" />`;
    })
    .join('');
}
$('range').onchange = drawChart;
$('chart').onpointermove = (e) => {
  const i = Math.min(
    59,
    Math.max(
      0,
      Math.floor(
        (60 * (e.clientX - e.currentTarget.getBoundingClientRect().left)) / e.currentTarget.clientWidth,
      ),
    ),
  );
  const width = Number($('range').value) / 60;
  $('hint').hidden = false;
  $('hint').textContent = (59 - i) * width + '–' + (60 - i) * width + 's ago · ' + buckets[i] + ' processed';
};
$('chart').onpointerleave = () => ($('hint').hidden = true);
setInterval(() => {
  if (!document.hidden && page === 'overview') drawChart();
}, 1000);

function explore() {
  const q = $('eventSearch').value.trim().toLowerCase();
  const status = $('eventFilter').value;
  const rows = (summary?.feed || [])
    .map((event) => {
      const state =
        event.kind === 'delivery.failed' ? 'failed' : event.processed_at ? 'processed' : 'waiting';
      if (status && state !== status) return '';
      if (![event.id, event.entity, event.topic, event.name, event.kind].join(' ').toLowerCase().includes(q))
        return '';
      return `<button class="event" data-event="${esc(event.id)}">${eventIcon(event.kind)}
      <span><span class="mono">${esc(event.name || event.kind)}</span><small>${esc(event.topic)} · ${esc(event.entity)}</small></span>
      <span class="pill ${state === 'processed' ? 'green' : state === 'failed' ? 'red' : 'orange'}">${label(state)}</span>
      <time>${clock(event.created_at)}</time></button>`;
    })
    .join('');
  render(
    'matches',
    rows || empty('search', 'No matching events', 'Try a different filter or place an order.'),
  );
}
$('eventSearch').oninput = $('eventFilter').onchange = explore;
$('matches').onclick = (e) => {
  const id = e.target.closest('[data-event]')?.dataset.event;
  const event = summary?.feed.find((item) => item.id === id);
  if (!event) return;
  if (event.kind === 'raw') return raw(id);
  show(
    'Event details',
    `<pre>${esc(JSON.stringify(event, null, 2))}</pre>` +
      (event.kind === 'delivery.failed'
        ? '<button data-dead>Dead letters</button>'
        : `<button data-order="${esc(event.entity)}">Inspect order</button>`),
  );
};
function toast(text) {
  $('toast').textContent = text;
  $('toast').hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => ($('toast').hidden = true), 3700);
}
function show(title, content) {
  detailID = '';
  $('modalTitle').textContent = title;
  $('content').innerHTML = content + '<p role="alert" id="error" class="error" hidden></p>';
  if (!modal.open) modal.showModal();
  modal.scrollTop = 0;
}
function report(e) {
  if (modal.open) {
    $('error').textContent = e.message;
    $('error').hidden = false;
  } else toast(e.message);
}
async function api(path, body, idempotency, credentials = { key, admin }) {
  if (window.eventFlowDemo) return window.eventFlowDemo(path, body, idempotency);
  const headers = { 'X-API-Key': credentials.key, 'Cache-Control': 'no-cache' };
  if (path.startsWith('/admin/')) headers['X-Admin-Key'] = credentials.admin;
  if (idempotency) headers['Idempotency-Key'] = idempotency;
  if (body) headers['Content-Type'] = 'application/json';
  const res = await fetch(path, {
    method: body ? 'POST' : 'GET',
    headers,
    body: body ? JSON.stringify(body) : null,
    signal: AbortSignal.timeout(8500),
  });
  const data = await res.json();
  if (!res.ok) {
    const message =
      {
        401: 'Check your API key in connection settings.',
        403: 'An admin key is required. Open connection settings.',
        429:
          data.error === 'daily quota exceeded'
            ? 'Daily quota reached. Resets at midnight UTC.'
            : 'Too many requests. Wait a moment and retry.',
      }[res.status] || data.error;
    throw Object.assign(new Error(message), { status: res.status });
  }
  return data;
}
async function post(path, body, requestKey) {
  // A timed-out response may already have committed. Retry that same purchase key.
  try {
    return await api(path, body, requestKey);
  } catch (e) {
    if (!requestKey || (e.status && e.status < 500 && e.status !== 429)) throw e;
    await delay(1100);
    return api(path, body, requestKey);
  }
}
function statusLink(online, text) {
  if (window.eventFlowDemo) {
    $('connection').textContent = 'Simulation';
    streamStatus();
    return;
  }
  const indicator = $('connection');
  indicator.classList.toggle('online', online && live);
  indicator.classList.toggle('polling', online && !live);
  indicator.title = online
    ? live
      ? 'WebSocket connected'
      : 'Checking every 1.5 seconds while reconnecting'
    : '';
  if (indicator.textContent !== text) indicator.textContent = text;
  streamStatus();
}
function streamStatus() {
  const state = $('streamStatus');
  state.className = paused ? 'indicator' : $('connection').className;
  state.textContent = paused ? 'Paused' : $('connection').textContent;
}
function setStats(data) {
  for (const field of ['stock', 'total', 'processed', 'failures']) $(field).textContent = count(data[field]);
  $('confirmed').textContent = count(data.confirmed) + ' confirmed';
  $('queued').textContent = count(data.queued) + ' in outbox';
  $('replays').textContent =
    count(data.replays) + (data.replays === 1 ? ' replay request' : ' replay requests');
  $('badge').hidden = !data.failures;
  $('badge').textContent = data.failures;
}
function orderRows(orders) {
  const items = page === 'overview' ? orders.slice(0, 6) : orders;
  render(
    'rows',
    items
      .map(
        (o) => `<tr data-order="${o.id}">
  <td><button class="plain mono" title="Inspect ${o.id}">${short(o.id)}</button></td>
  <td>${o.quantity}</td><td>${o.failed && o.payment === 'timeout' ? 'Timeout' : label(o.payment_status)}</td>
  <td>${pill(o.failed ? 'blocked' : o.status)}</td>
  <td><span class="time" title="${new Date(o.created_at).toLocaleString()}">${clock(o.created_at)}</span></td>
  <td>${icon('chevron')}</td></tr>`,
      )
      .join('') ||
      '<tr><td colspan="6">' +
        empty(
          'bag',
          'No orders found',
          summary.total ? 'Try a different filter.' : 'Create an order to start the pipeline.',
        ) +
        '</td></tr>',
  );
  $('prev').disabled = !offset;
  $('next').disabled = orders.length < 25;
  $('page').textContent = 'Page ' + (offset / 25 + 1);
}
function eventIcon(kind) {
  const [symbol, color] = {
    'order.created': ['bag', 'blue'],
    'order.confirmed': ['check', 'green'],
    'order.cancelled': ['x', 'grey'],
    'inventory.reserved': ['box', 'orange'],
    'inventory.released': ['box', 'violet'],
    'inventory.rejected': ['box', 'red'],
    'payment.authorized': ['card', 'green'],
    'payment.declined': ['card', 'red'],
    'payment.refunded': ['card', 'violet'],
    'refund.requested': ['refresh', 'orange'],
    'delivery.failed': ['warning', 'red'],
  }[kind] || ['activity', 'blue'];
  return `<span class="event-icon ${color}">${icon(symbol)}</span>`;
}
function stream() {
  if (paused || !summary) return;
  render(
    'feed',
    summary.feed
      .map((e) => {
        const action =
          e.kind === 'delivery.failed'
            ? 'data-dead'
            : e.kind === 'raw'
              ? `data-raw="${e.id}"`
              : `data-order="${e.entity}"`;
        const sub =
          e.kind === 'raw' ? esc(e.entity) : e.kind === 'delivery.failed' ? 'Dead letters' : short(e.entity);
        return `<button class="event" ${action}>${eventIcon(e.kind)}<span><span class="mono">${esc(e.name || e.kind)}</span><small>${sub} · ${e.topic}</small></span><time class="time">${clock(e.created_at)}</time></button>`;
      })
      .join('') || empty('activity', 'Waiting for events', 'Order events appear here as they arrive.'),
  );
}

// Each logical stage reflects an observed record. Playback only changes the view.
let animation = 0,
  frame = 6,
  recorded = null,
  watched = false;
function graph() {
  const o = latest;
  const received = history.find((e) => e.kind === 'order.created');
  const passed = received?.processed_at;
  const blocked = failed.some((f) => f.order_id === o?.id && o);
  const state = o?.status;
  const stages = [
    ['gateway', 'API gateway', o ? 'Accepted' : 'Request'],
    ['kafka', 'Kafka', passed ? 'Delivered' : o ? 'Queued' : 'Event bus'],
    ['box', 'Inventory', label(o?.reservation) || 'Stock'],
    [
      'card',
      'Payment',
      o?.reservation === 'rejected'
        ? 'Skipped'
        : blocked && !o?.payment_status
          ? 'Timed out'
          : label(o?.payment_status),
    ],
    ['receipt', 'Order service', label(state)],
    ['bell', 'Notification', o?.notifications ? o.notifications + ' sent' : '—'],
  ];
  const idle = ['Request', 'Event bus', 'Reservation', 'Authorization', 'Order status', 'Delivery'];
  const completed = [
    !!o,
    !!passed,
    !!o?.reservation,
    !!o?.payment_status,
    state === 'confirmed' || state === 'cancelled',
    !!o?.notifications,
  ];
  const waiting = completed.findIndex((done, i) => !done && stages[i][2] !== 'Skipped');
  render(
    'graph',
    stages
      .map(([symbol, name, desc], i) => {
        const shown = !!o && (!recorded || !!recorded[i]);
        if (recorded) desc = recorded[i];
        const bad = shown && ['Rejected', 'Timed out', 'Declined'].includes(desc);
        const ok = shown && (recorded ? !bad : completed[i]);
        const active = frame < 6 ? i === frame : shown && !blocked && i === waiting;
        const mark = bad ? 'x' : ok ? 'check' : null;
        return `<div class="stage ${ok ? 'done' : ''} ${bad ? 'warn' : ''} ${active ? 'active' : ''}">
    ${i < 5 ? '<span class="wire"></span>' : ''}<div class="node">${icon(symbol)}${mark ? '<span class="check">' + icon(mark) + '</span>' : ''}</div>
    <strong>${name}</strong><small>${shown ? (desc === '—' ? 'Waiting' : desc) : idle[i]}</small></div>`;
      })
      .join(''),
  );
  $('traceOrder').disabled = !o;
  $('traceOrder').textContent = o ? short(o.id) : '';
  $('play').disabled = !o || frame < 6 || !history.length;
  $('play').innerHTML = frame < 6 ? 'Playing…' : icon('play') + 'Play trace';
}
async function play() {
  const id = ++animation;
  const steps = [];
  let sent = 0;
  for (const event of history) {
    switch (event.kind) {
      case 'order.created':
        steps.push([0, 'Accepted'], [1, event.processed_at ? 'Delivered' : 'Queued']);
        break;
      case 'inventory.reserved':
        steps.push([2, 'Reserved']);
        break;
      case 'inventory.rejected':
        steps.push([2, 'Rejected']);
        break;
      case 'inventory.released':
        steps.push([2, 'Released']);
        break;
      case 'payment.authorized':
        steps.push([3, 'Authorized']);
        break;
      case 'payment.declined':
        steps.push([3, 'Declined']);
        break;
      case 'payment.refunded':
        steps.push([3, 'Refunded']);
        break;
      case 'refund.requested':
        steps.push([4, 'Refunding']);
        break;
      case 'order.cancelled':
      case 'order.confirmed':
        steps.push([4, label(event.kind.split('.')[1])]);
        if (event.processed_at) steps.push([5, ++sent + ' sent']);
        break;
    }
  }
  if (latest.payment === 'timeout' && !latest.payment_status && failed.some((f) => f.order_id === latest.id))
    steps.push([3, 'Timed out']);
  recorded = [];
  for (const [stage, description] of steps) {
    if (id !== animation) return;
    frame = stage;
    recorded[stage] = description;
    graph();
    await delay(560);
  }
  if (id === animation) {
    frame = 6;
    recorded = null;
    graph();
    sync();
  }
}
function deadLetters() {
  if (forbidden) {
    render(
      'failedRows',
      empty(
        'settings',
        'Admin access required',
        'Enter the admin key to inspect and replay failed deliveries.',
        '<button data-settings>Connection settings</button>',
      ),
    );
    return;
  }
  render(
    'failedRows',
    failed
      .map(
        (f) => `<div class="row">${eventIcon('delivery.failed')}
  <div><h3>${esc(f.message)}</h3><p>${esc(f.topic)} · ${f.attempts} attempts · ${new Date(f.failed_at).toLocaleString()}</p>
  <small>Event ${esc(f.event_id || 'unverified')}</small></div>
  ${f.order_id ? `<button class="text mono" data-order="${f.order_id}">${short(f.order_id)}</button>` : ''}
  ${f.event_id ? replayButton(f.event_id) : '<small>Cannot replay</small>'}</div>`,
      )
      .join('') ||
      empty(
        'inbox',
        'No failed deliveries',
        'Choose Simulate timeout to test recovery. Stock stays reserved until you replay and refund the order.',
      ),
  );
}
function replayButton(id) {
  return `<button class="slim" data-replay="${id}">${icon('refresh')} Replay</button>`;
}
async function getFailed() {
  try {
    const data = await api('/admin/failures');
    forbidden = false;
    return data;
  } catch (e) {
    if (e.status !== 403) throw e;
    forbidden = true;
    return [];
  }
}
// The socket carries the overview and first order page. Filters, older orders,
// sales and privileged failure details still use the authenticated HTTP API.
async function sync(snapshot) {
  if (polling) {
    dirty = true;
    pendingSnapshot = snapshot;
    return;
  }
  polling = true;
  const current = version;
  try {
    const query = new URLSearchParams(
      page === 'orders'
        ? { search: $('search').value.trim().replace(/^#/, ''), status: $('filter').value, offset }
        : {},
    );
    const filtered = page === 'orders' && (offset || query.get('search') || query.get('status'));
    const [data, orders] = await Promise.all([
      snapshot?.dashboard ?? api('/dashboard'),
      page === 'failures' ? [] : snapshot && !filtered ? snapshot.orders : api('/orders?' + query),
    ]);
    if (current !== version) return;
    const id = detailID || (page === 'overview' ? orders[0]?.id : null);
    const included = id && id === snapshot?.latest?.id;
    const [order, events, errors] = await Promise.all([
      included ? snapshot.latest : id ? api('/orders/' + id) : null,
      included ? snapshot.history : id ? api('/orders/' + id + '/events') : [],
      page === 'failures' || (data.failures && (detailID || orders[0]?.failed)) ? getFailed() : [],
    ]);
    if (current !== version) return;
    summary = data;
    failed = errors;
    setStats(data);
    recordActivity(data.processed);
    if (page === 'events') explore();
    if (page !== 'failures') orderRows(orders);
    else deadLetters();
    if (page === 'overview') {
      stream();
      if (!detailID && frame === 6) {
        const changed = order && watched && (order.id !== latest?.id || events.length !== history.length);
        watched = true;
        latest = order;
        history = events;
        graph();
        if (changed && !matchMedia('(prefers-reduced-motion: reduce)').matches) play();
      }
    }
    if (detailID && id === detailID && modal.open) details(order, events);
    await refreshBatch();
    $('problem').hidden = true;
    $('sync').textContent = 'Updated ' + clock(Date.now());
    statusLink(true, live ? 'Live' : 'Polling');
  } catch (e) {
    if (current !== version) return;
    statusLink(false, e.status === 401 ? 'Locked' : 'Disconnected');
    $('problem').hidden = false;
    $('problem').textContent = e.status
      ? e.message
      : 'Gateway unreachable. Check that EventFlow is running. Retrying…';
    if (detailID) report(e);
  } finally {
    polling = false;
    if (dirty) {
      dirty = false;
      const next = pendingSnapshot;
      pendingSnapshot = undefined;
      sync(next);
    }
  }
}
function navigate() {
  page = ['orders', 'failures', 'events'].includes(location.hash.slice(1))
    ? location.hash.slice(1)
    : 'overview';
  version++;
  offset = 0;
  animation++;
  frame = 6;
  recorded = null;
  document
    .querySelectorAll('nav a')
    .forEach((a) => a.classList.toggle('active', a.getAttribute('href') === '#' + page));
  const [title, desc] = {
    overview: ['Overview', 'Monitor order processing and simulate a flash sale.'],
    events: ['Event explorer', 'Search the latest 30 events by ID, entity, topic or type.'],
    orders: ['Orders', 'Select an order to inspect its events or request a refund.'],
    failures: [
      'Dead letters',
      'Review failed events and replay them after recovery. Showing the latest 100 unresolved deliveries.',
    ],
  }[page];
  $('title').textContent = title;
  $('subtitle').textContent = desc;
  document.title = 'EventFlow · ' + title;
  $('overview').hidden = $('recentHead').hidden = $('eventPanel').hidden = page !== 'overview';
  $('filters').hidden = $('pager').hidden = page !== 'orders';
  $('explorer').hidden = page !== 'events';
  $('panels').hidden = page === 'failures' || page === 'events';
  $('dead').hidden = page !== 'failures';
  $('panels').classList.toggle('split', page === 'overview');
  window.scrollTo(0, 0);
  sync();
}
function settings() {
  if (batch?.busy) return toast('Wait for the simulation to finish before switching accounts.');
  show(
    'Connection settings',
    `<form id="credentials"><label>API key<input name="key" required type="password" autocomplete="off"></label>
 <label>Admin key<input name="admin" type="password" autocomplete="off"></label>
 <p class="note">The local defaults are prefilled. Custom keys are used in this tab until you reload. The admin key unlocks failure details and replay.</p>
 <button class="primary full">Connect</button></form>`,
  );
  const form = $('credentials');
  form.elements.key.value = key;
  form.elements.admin.value = admin;
  form.onsubmit = async (e) => {
    e.preventDefault();
    const next = { key: form.elements.key.value, admin: form.elements.admin.value };
    form.querySelector('button').disabled = true;
    try {
      const data = await api('/dashboard', null, null, next);
      if (next.admin) await api('/admin/failures', null, null, next);
      if (!form.isConnected || !modal.open || batch?.busy) return;
      disconnect();
      if (key !== next.key) {
        previousCount = undefined;
        samples = [];
        render('matches', '');
        $('eventSearch').value = $('eventFilter').value = '';
        batch = null;
        drawBatch();
        try {
          sessionStorage.removeItem('eventflow.sale');
        } catch {}
        $('search').value = $('filter').value = '';
        summary = data;
        setStats(data);
        latest = null;
        history = [];
        watched = false;
        render('rows', '');
        render('feed', '');
        graph();
      }
      failed = [];
      render('failedRows', '');
      ({ key, admin } = next);
      modal.close();
      navigate();
      connect();
      toast('Connected to EventFlow');
    } catch (err) {
      if (form.isConnected) report(err);
    } finally {
      form.querySelector('button').disabled = false;
    }
  };
}
function newOrder(initial = 'approve') {
  show(
    'New order',
    `<form id="purchase">
  <div class="form-row"><label>Product<input value="flash" readonly></label>
  <label>Quantity<input name="qty" type="number" min="1" max="10000" required value="1"></label></div>
  <fieldset><legend>Simulate payment</legend><div class="choices">${['approve', 'decline', 'timeout'].map((m) => `<label><input name="mode" type="radio" value="${m}" ${initial === m ? 'checked' : ''}>${label(m)}</label>`).join('')}</div></fieldset>
  <p class="note" id="explain"></p>
  <div class="calc"><span>Available stock</span><b>${summary?.stock ?? '—'} units</b></div>
  <button id="submit" class="primary full">${icon('plus')} Place order</button>
 </form>`,
  );
  const form = $('purchase');
  const explain = () => {
    $('explain').textContent = {
      approve: 'Reserve the units and authorize payment. Cancel the order later to refund it.',
      decline: 'Decline the payment and release the reserved units automatically.',
      timeout:
        'Keep stock reserved while payment retries. Open Dead letters after four attempts to replay the event.',
    }[form.elements.mode.value];
  };
  form.onchange = explain;
  explain();
  let requestKey, previous;
  form.onsubmit = async (e) => {
    e.preventDefault();
    const payment = form.elements.mode.value;
    const body = { sku: 'flash', quantity: Number(form.elements.qty.value), payment };
    if (previous !== JSON.stringify(body)) requestKey = crypto.randomUUID();
    previous = JSON.stringify(body);
    $('submit').disabled = true;
    try {
      const o = await post('/orders', body, requestKey);
      if (!form.isConnected) return;
      modal.close();
      if (payment === 'timeout') location.hash = 'failures';
      else location.hash = 'overview';
      toast(
        short(o.id) + (payment === 'timeout' ? ' submitted. Waiting for payment retries…' : ' submitted'),
      );
      version++;
      sync();
    } catch (err) {
      if (form.isConnected) {
        report(err);
        $('submit').disabled = false;
      }
    }
  };
}
function inspect(id) {
  show('Order details', '<div id="details">Loading order…</div>');
  detailID = id;
  version++;
  sync();
}
function details(o, events) {
  const failure = failed.find((f) => f.order_id === o.id);
  const note = failure
    ? `<div class="banner">${esc(failure.message)} ${replayButton(failure.event_id)}</div>`
    : o.status === 'pending' && o.payment === 'timeout'
      ? '<p class="note">Payment timed out. Check Dead letters for recovery after retries finish.</p>'
      : '';
  render(
    'details',
    `<div class="between"><span class="mono id">${o.id}</span>${pill(failure ? 'blocked' : o.status)}</div>
 <dl>${[
   ['Product', o.sku + ' × ' + o.quantity],
   ['Inventory', label(o.reservation)],
   ['Payment', label(o.payment_status)],
   ['Notifications', o.notifications],
   ['Simulation', label(o.payment)],
   ['Created', clock(o.created_at)],
 ]
   .map(([k, v]) => `<div><dt>${k}</dt><dd>${esc(v)}</dd></div>`)
   .join('')}</dl>
 ${o.reason ? `<p class="note">Reason · ${esc(label(o.reason))}</p>` : ''}
 ${note}<div class="details"><h3>Order events</h3><ol class="steps">${events.map((e) => `<li title="${e.id}">${eventIcon(e.kind)}<span class="mono">${e.kind}<small>${e.topic} · ${e.processed_at ? 'Processed' : 'Waiting'}</small></span><time class="dim">${clock(e.created_at)}</time></li>`).join('')}</ol></div>
 ${o.status === 'confirmed' ? `<button class="full danger" data-refund="${o.id}">Cancel order &amp; refund</button>` : ''}`,
  );
}
async function raw(id) {
  show('Application event', '<div id="raw">Loading…</div>');
  try {
    const data = await api('/events/' + id);
    render(
      'raw',
      `<h3>${esc(data.event.type)}</h3><p class="note">Entity · ${esc(data.event.entity_id)}</p>
   <p class="note">${data.processed_at ? 'Processed at ' + clock(data.processed_at) : 'Awaiting delivery'}</p><pre>${esc(JSON.stringify(data.event.data, null, 2))}</pre>`,
    );
  } catch (e) {
    report(e);
  }
}
let batch = null;
function remember() {
  if (window.eventFlowDemo || !batch) return;
  try {
    sessionStorage.setItem('eventflow.sale', JSON.stringify({ id: batch.id, n: batch.n }));
  } catch {}
}
function flash() {
  if (batch) {
    show('Flash sale results', '<div id="results"></div>');
    drawBatch();
    sync();
    return;
  }
  show(
    'Flash sale',
    `<form id="sale">
  <p class="note">Send concurrent orders for one unit of <b>flash</b> each. These orders use the same inventory as manual purchases.</p>
  <div class="calc"><span>Available stock</span><b>${summary?.stock ?? '—'} units</b></div>
  <label>Number of buyers<input type="number" name="buyers" min="2" max="150" value="25" required></label>
  <p class="note">Up to six requests run at once. Each payment is set to approve. You can refund the whole batch from its results.</p>
  <button class="primary full">${icon('zap')} Start flash sale</button>
 </form>`,
  );
  const form = $('sale');
  form.onsubmit = (e) => {
    e.preventDefault();
    batch = {
      id: crypto.randomUUID(),
      n: Number(form.elements.buyers.value),
      orders: [],
      busy: 'Sending orders',
      errors: 0,
    };
    remember();
    flash();
    runBatch(false);
  };
}
function totals() {
  const { orders, n } = batch;
  const by = (state) => orders.filter((o) => o.status === state).length;
  return {
    confirmed: by('confirmed'),
    cancelled: by('cancelled'),
    pending: by('pending') + by('refunding'),
    missing: n - orders.length,
  };
}
function drawBatch() {
  $('batch').hidden = !batch;
  if (!batch) return;
  const { orders, n, busy, errors } = batch;
  const { confirmed, cancelled, pending, missing } = totals();
  const title = busy || (pending ? 'Processing orders' : missing ? 'Incomplete sale' : 'Flash sale results');
  $('batch').textContent =
    title + ' · ' + orders.length + ' / ' + n + ' orders · ' + confirmed + ' confirmed — View results →';
  if (!$('results')) return;
  render(
    'results',
    `<div class="between"><h3>${title}</h3><b>${orders.length} / ${n}</b></div>
 <progress max="${n}" value="${confirmed + cancelled}"></progress>
 <dl><div><dt>Confirmed</dt><dd>${confirmed}</dd></div><div><dt>Processing</dt><dd>${pending}</dd></div>
 <div><dt>Out of stock</dt><dd>${orders.filter((o) => o.reason === 'out_of_stock').length}</dd></div>
 <div><dt>Refunded</dt><dd>${orders.filter((o) => o.reason === 'customer_cancelled').length}</dd></div></dl>
 ${errors ? '<p class="error">' + errors + ' requests returned errors. Check the results before retrying.</p>' : ''}
 ${!busy && missing ? '<button class="full" id="retryBatch">Retry missing requests</button>' : ''}
 ${!busy && confirmed ? '<button id="refundBatch" class="full" ' + (pending ? 'disabled' : '') + '>Refund ' + confirmed + ' confirmed orders</button>' : ''}
 ${!busy && !pending ? '<button id="finishBatch" class="full primary">Finish simulation</button><p class="note">Finishing closes these results. Confirmed orders will keep their stock unless you refund them.</p>' : '<p class="note">You can close this dialog and return using the results banner.</p>'}`,
  );
}
async function refreshBatch() {
  if (!batch) return;
  const target = batch;
  const rows = await api('/orders?sale=' + target.id);
  if (target === batch) {
    target.orders = rows;
    drawBatch();
  }
}
async function runBatch(refund) {
  const target = batch;
  const jobs = refund
    ? target.orders.filter((o) => o.status === 'confirmed')
    : Array.from({ length: target.n }, (_, i) => i);
  target.busy = refund ? 'Requesting refunds' : 'Sending orders';
  target.errors = 0;
  drawBatch();
  async function worker() {
    while (jobs.length) {
      const job = jobs.shift();
      try {
        if (refund) await post('/orders/' + job.id + '/cancel', {});
        else
          await post(
            '/orders',
            { sku: 'flash', quantity: 1, payment: 'approve' },
            'sale.' + target.id + '.' + job,
          );
      } catch {
        target.errors++;
      }
      await delay(45);
    }
  }
  await Promise.all(Array.from({ length: 6 }, worker));
  try {
    await refreshBatch();
  } catch (e) {
    report(e);
  }
  target.busy = '';
  drawBatch();
  sync();
}
function filterOrders() {
  offset = 0;
  version++;
  sync();
}
document.addEventListener('click', async (e) => {
  const el = e.target.closest(
    '[data-order],[data-raw],[data-replay],[data-refund],[data-settings],[data-dead],button',
  );
  if (!el) return;
  const action = el.closest('[data-order]') || el;
  const d = action.dataset;
  if (d.order) return inspect(d.order);
  if (d.raw) return raw(d.raw);
  if ('dead' in d) {
    modal.close();
    location.hash = 'failures';
    return;
  }
  if ('settings' in d) return settings();
  if (d.replay || d.refund) {
    el.disabled = true;
    try {
      await api(d.replay ? '/admin/events/' + d.replay + '/replay' : '/orders/' + d.refund + '/cancel', {});
      if (modal.open) modal.close();
      toast(
        d.replay
          ? 'Replay queued. The failure clears after processing.'
          : 'Refund requested. Inventory will be released.',
      );
      version++;
      sync();
    } catch (e) {
      el.disabled = false;
      report(e);
    }
  }
  switch (el.id) {
    case 'refundBatch':
      runBatch(true);
      break;
    case 'retryBatch':
      runBatch(false);
      break;
    case 'finishBatch':
      batch = null;
      try {
        sessionStorage.removeItem('eventflow.sale');
      } catch {}
      drawBatch();
      modal.close();
      break;
  }
});
$('settings').onclick = window.eventFlowDemo ? () => location.reload() : settings;
$('close').onclick = () => modal.close();
modal.onclose = () => {
  detailID = '';
  version++;
  sync();
};
$('new').onclick = () => newOrder();
$('timeout').onclick = () => newOrder('timeout');
$('flash').onclick = $('batch').onclick = flash;
$('play').onclick = play;
$('traceOrder').onclick = () => inspect(latest.id);
$('refresh').onclick = () => sync();
$('pause').onclick = () => {
  paused = !paused;
  const name = paused ? 'Resume event stream' : 'Pause event stream';
  $('pause').title = name;
  $('pause').setAttribute('aria-label', name);
  $('pause').innerHTML = icon(paused ? 'play' : 'pause');
  streamStatus();
  stream();
};
$('filter').onchange = filterOrders;
$('search').oninput = filterOrders;
$('prev').onclick = () => {
  offset = Math.max(0, offset - 25);
  version++;
  sync();
};
$('next').onclick = () => {
  offset += 25;
  version++;
  sync();
};
try {
  const stored = !window.eventFlowDemo && JSON.parse(sessionStorage.getItem('eventflow.sale'));
  if (
    stored &&
    /^[a-f0-9-]{36}$/.test(stored.id) &&
    Number.isInteger(stored.n) &&
    stored.n >= 2 &&
    stored.n <= 150
  )
    batch = { id: stored.id, n: stored.n, orders: [], errors: 0, busy: '' };
} catch {}
let socket,
  deadline,
  live = false,
  retryAt = 0,
  backoff = 1500;
function disconnect() {
  const old = socket;
  socket = undefined;
  live = false;
  retryAt = 0;
  backoff = 1500;
  pendingSnapshot = undefined;
  old?.close();
}
function connect() {
  if (window.eventFlowDemo) return;
  if (document.hidden || socket || Date.now() < retryAt || !window.WebSocket) return;
  const url = new URL('/ws/orders', location.href);
  url.protocol = location.protocol === 'https:' ? 'wss:' : 'ws:';
  let ws;
  try {
    ws = new WebSocket(url);
  } catch {
    // Browser policy can prevent the upgrade before a socket even exists.
    retryAt = Date.now() + 30000;
    return;
  }
  socket = ws;
  deadline = Date.now() + 8000;
  ws.onopen = () => {
    if (socket === ws) ws.send(key);
  };
  ws.onmessage = (event) => {
    if (socket !== ws) return;
    live = true;
    backoff = 1500;
    // Even without changes the gateway reconciles every 15 seconds.
    deadline = Date.now() + 22000;
    sync(JSON.parse(event.data));
  };
  ws.onclose = () => {
    if (socket !== ws) return;
    socket = undefined;
    live = false;
    retryAt = Date.now() + backoff;
    backoff = Math.min(backoff * 2, 30000);
    if (!document.hidden) sync();
  };
}
window.addEventListener('hashchange', navigate);
document.addEventListener('visibilitychange', () => {
  if (document.hidden) return disconnect();
  sync();
  connect();
});
navigate();
connect();
setInterval(() => {
  if (document.hidden) return;
  if (socket && Date.now() > deadline) disconnect();
  if (!live) sync();
  connect();
}, 1500);
