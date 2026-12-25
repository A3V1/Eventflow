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
async function request(path, method = 'GET', body) {
  const current = generation;
  const headers = { 'X-API-Key': $('api').value, 'Content-Type': 'application/json' };
  if (path.startsWith('/admin/')) headers['X-Admin-Key'] = $('admin').value;
  const response = window.demoRequest
    ? window.demoRequest(path, method, body)
    : await fetch(path, { method, headers, body: JSON.stringify(body), redirect: 'error' });
  const data = await response.json();
  if (current !== generation) throw new DOMException('Project changed', 'AbortError');
  notice(method + ' ' + path + ' · ' + response.status);
  if (!response.ok) throw Error(response.status + ' · ' + data.error);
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
  dismiss();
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
  if (resource === 'deliveries') {
    const totals = new Map();
    for (const { status } of items) totals.set(status, (totals.get(status) || 0) + 1);
    $('counts').textContent = Array.from(totals, ([status, n]) => n + ' ' + status).join(' / ');
  }
  if (!items.length) $(resource).textContent = 'No ' + resource + ' yet.';
  for (const item of items) {
    const row = document.createElement('div');
    row.className = 'row';
    const delivery = resource === 'deliveries';
    const label = document.createElement('span');
    label.textContent = delivery
      ? [item.target, item.status, item.event_id, item.attempts + ' attempts', item.last_result]
          .filter(Boolean)
          .join(' · ')
      : (item.name || item.source + ' / ' + item.type + ' → ' + item.target) +
        (item.revoked_at || item.disabled_at ? ' · inactive' : '');
    row.append(label);
    if (delivery ? item.status === 'failed' : !item.revoked_at && !item.disabled_at) {
      const button = document.createElement('button');
      button.textContent = delivery ? 'Replay' : item.name ? 'Revoke' : 'Disable';
      action(button, async () => {
        await request(path + '/' + item.id + (delivery ? '/replay' : ''), delivery ? 'POST' : 'DELETE');
        await list(resource);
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
  for (const resource of ['keys', 'subscriptions', 'deliveries']) await list(resource);
  notice('Project loaded.');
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
});
action('lookup', () => {
  if (!/^[0-9a-f-]{36}$/.test($('event').value)) throw Error('Enter an event UUID');
  return request('/events/' + $('event').value);
});
action('reload', () => list('deliveries'));

action('copySecret', () =>
  navigator.clipboard
    .writeText($('secret').querySelector('pre').textContent)
    .then(() => notice('Secret copied.')),
);
action('copyResponse', () =>
  navigator.clipboard.writeText($('output').textContent).then(() => notice('Response copied.')),
);
if (window.demoRequest) $('refresh').click();
