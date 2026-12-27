// Separate, in-memory developer sandbox. This page has no network access.
(() => {
  const store = { targets: ['Email', 'Analytics (fails once)'], keys: [], subscriptions: [], deliveries: [] };
  const events = new Map();
  const id = () => crypto.randomUUID();
  // Preserve the original failed outcome when a visitor replays a delivery.
  const hours = new Map();
  const hourMS = 3600000;
  const bucket = (time) => Math.floor(time / hourMS) * hourMS;
  function emptyHour(time) {
    return {
      bucket: new Date(time).toISOString(),
      delivered: 0,
      failed: 0,
      retries: 0,
      timed: 0,
      duration_us: 0,
    };
  }
  function record(time, status, ms) {
    const since = bucket(time);
    const summary = hours.get(since) || emptyHour(since);
    summary[status]++;
    summary.timed++;
    summary.duration_us += ms * 1000;
    hours.set(since, summary);
  }
  function health() {
    const now = bucket(Date.now());
    return {
      queue: {
        failed: store.deliveries.filter((d) => d.status === 'failed' && !d.subscription?.disabled_at).length,
        pending: 0,
        overdue_seconds: 0,
      },
      hours: Array.from({ length: 24 }, (_, i) => {
        const since = now - (23 - i) * hourMS;
        return hours.get(since) || emptyHour(since);
      }),
    };
  }
  // Optional history for testing pagination without sending 120 examples.
  window.seedHistory = () => {
    const start = Date.now() - 60000;
    for (let i = 0; i < 120; i++) {
      const event = { id: id(), type: 'cart.created', entity_id: 'sample-' + i, data: { items: 1 } };
      events.set(event.id, event);
      const time = start - Math.floor(21 * hourMS * (i / 120) ** 1.35);
      const row = { event_id: event.id, created_at: new Date(time).toISOString(), attempts: 1 };
      record(time, 'delivered', 45 + ((i * 13) % 80));
      if (i === 119) record(time, 'failed', 420);
      store.deliveries.push({
        ...row,
        id: id(),
        target: store.targets[0],
        status: 'delivered',
        last_result: 'HTTP 204',
      });
      if (i === 119)
        store.deliveries.push({
          ...row,
          id: id(),
          target: store.targets[1],
          status: 'failed',
          last_result: 'HTTP 503',
        });
    }
  };
  function historyPage(params) {
    const cursor = params.get('cursor');
    const start = cursor ? store.deliveries.findIndex((d) => d.id === cursor) + 1 : 0;
    const limit = Number(params.get('limit') || 100);
    const items = store.deliveries
      .slice(start)
      .filter((d) => ['target', 'event_id', 'status'].every((k) => !params.has(k) || d[k] === params.get(k)));
    const data = items.slice(0, limit).map((d) => ({ ...d, active: !d.subscription?.disabled_at }));
    const headers = new Headers();
    if (items.length > limit) headers.set('X-Next-Cursor', data.at(-1).id);
    return { ok: true, status: 200, headers, json: async () => data };
  }
  function run(path, method, body) {
    if (path === '/admin/webhooks/health') return health();
    const [, area, resource, key] = path.split('/');
    if (area === 'events') {
      if (method === 'GET') {
        if (!events.has(resource)) throw Error('Event not found in this session.');
        return events.get(resource);
      }
      if (
        !Array.isArray(body) ||
        !body.length ||
        body.length > 100 ||
        body.some(
          (e) =>
            !e ||
            typeof e.id !== 'string' ||
            !/^[a-f0-9-]{36}$/.test(e.id) ||
            typeof e.type !== 'string' ||
            !e.type.trim(),
        )
      )
        throw Error('Send 1–100 events with UUIDs and event types.');
      for (const event of body) {
        if (events.has(event.id)) continue;
        events.set(event.id, event);
        for (const sub of store.subscriptions) {
          if (sub.disabled_at || sub.source !== 'app' || !['*', event.type].includes(sub.type)) continue;
          const failed = sub.target === store.targets[1];
          record(Date.now(), failed ? 'failed' : 'delivered', failed ? 310 : 72);
          store.deliveries.unshift({
            id: id(),
            created_at: new Date().toISOString(),
            subscription: sub,
            target: sub.target,
            event_id: event.id,
            status: failed ? 'failed' : 'delivered',
            attempts: 1,
            last_result: failed ? 'HTTP 503' : 'HTTP 200',
          });
        }
      }
      return { accepted: body.length, message: 'Refresh deliveries to inspect matching subscriptions.' };
    }
    const list = store[resource];
    if (method === 'GET') return list;
    if (key) {
      const item = list.find((x) => x.id === key);
      if (method === 'DELETE')
        item[resource === 'keys' ? 'revoked_at' : 'disabled_at'] = new Date().toISOString();
      else {
        record(Date.now(), 'delivered', 86);
        Object.assign(item, { status: 'delivered', attempts: item.attempts + 1, last_result: 'HTTP 200' });
      }
      return item;
    }
    if (!(body.name || body.type)?.trim()) throw Error('Please enter a name or event type.');
    const item = { id: id(), ...body };
    list.unshift(item);
    return { ...item, secret: 'example_' + id() };
  }
  window.demoRequest = (path, method, body) => {
    const url = new URL(path, 'https://demo.invalid');
    if (method === 'GET' && url.pathname === '/admin/deliveries') return historyPage(url.searchParams);
    const result = run(path, method, body);
    return { ok: true, status: path === '/events' ? 202 : 200, json: async () => structuredClone(result) };
  };
})();
