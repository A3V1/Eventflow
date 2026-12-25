// Separate, in-memory developer sandbox. This page has no network access.
(() => {
  const store = { targets: ['Email', 'Analytics (fails once)'], keys: [], subscriptions: [], deliveries: [] };
  const events = new Map();
  const id = () => crypto.randomUUID();
  // Optional history for testing pagination without sending 120 examples.
  window.seedHistory = () => {
    const start = Date.now() - 60000;
    for (let i = 0; i < 120; i++) {
      const event = { id: id(), type: 'cart.created', entity_id: 'sample-' + i, data: { items: 1 } };
      events.set(event.id, event);
      const row = { event_id: event.id, created_at: new Date(start - i * 60000).toISOString(), attempts: 1 };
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
      else Object.assign(item, { status: 'delivered', attempts: item.attempts + 1, last_result: 'HTTP 200' });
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
