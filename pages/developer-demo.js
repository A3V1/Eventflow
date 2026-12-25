// Separate, in-memory developer sandbox. This page has no network access.
(() => {
  const store = { targets: ['Email', 'Analytics (fails once)'], keys: [], subscriptions: [], deliveries: [] };
  const events = new Map();
  const id = () => crypto.randomUUID();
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
            target: sub.target,
            event_id: event.id,
            status: failed ? 'failed' : 'delivered',
            attempts: 1,
            last_result: failed ? '503' : '200',
          });
        }
      }
      return { accepted: body.length, message: 'Refresh deliveries to inspect matching subscriptions.' };
    }
    const list = store[resource];
    if (method === 'GET') return resource === 'deliveries' ? list.slice(0, 100) : list;
    if (key) {
      const item = list.find((x) => x.id === key);
      if (method === 'DELETE')
        item[resource === 'keys' ? 'revoked_at' : 'disabled_at'] = new Date().toISOString();
      else Object.assign(item, { status: 'delivered', attempts: item.attempts + 1, last_result: '200' });
      return item;
    }
    if (!(body.name || body.type)?.trim()) throw Error('Please enter a name or event type.');
    const item = { id: id(), ...body };
    list.unshift(item);
    return { ...item, secret: 'example_' + id() };
  }
  window.demoRequest = (path, method, body) => {
    const result = run(path, method, body);
    return { ok: true, status: path === '/events' ? 202 : 200, json: async () => structuredClone(result) };
  };
})();
