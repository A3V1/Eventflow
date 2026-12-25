// Standalone simulation for GitHub Pages. Each page load starts a new sale.
(() => {
  const orders = [], events = [], failures = [], requests = new Map();
  let stock = 100, replays = 0;
  const now = () => new Date().toISOString();

  function emit(order, kind, topic) {
    const event = { id: crypto.randomUUID(), entity: order.id, kind, topic,
      created_at: now(), processed_at: now() };
    events.unshift(event);
    return event;
  }

  function finish(order, reason) {
    order.status = reason ? 'cancelled' : 'confirmed';
    order.reason = reason;
    order.notifications++;
    emit(order, 'order.' + order.status, 'notifications.events');
  }

  function release(order, reason) {
    stock += order.quantity;
    order.reservation = 'released';
    emit(order, 'inventory.released', 'orders.events');
    finish(order, reason);
  }

  function approve(order) {
    order.payment_status = 'authorized';
    emit(order, 'payment.authorized', 'orders.events');
    finish(order);
  }

  function checkout(body, key) {
    if (requests.has(key)) return requests.get(key);
    const order = { ...body, id: crypto.randomUUID(), created_at: now(),
      notifications: 0, status: 'pending', sale: key.split('.')[1] };
    requests.set(key, order);
    orders.unshift(order);
    emit(order, 'order.created', 'inventory.commands');
    if (stock < body.quantity) {
      order.reservation = 'rejected';
      emit(order, 'inventory.rejected', 'orders.events');
      finish(order, 'out_of_stock');
      return order;
    }
    stock -= body.quantity;
    order.reservation = 'reserved';
    const payment = emit(order, 'inventory.reserved', 'payments.commands');
    if (body.payment === 'timeout') {
      payment.processed_at = null;
      order.failed = true;
      failures.unshift({order_id: order.id, event_id: payment.id, topic: payment.topic,
        attempts: 4, message: 'Simulated payment timeout', failed_at: now()});
      emit(order, 'delivery.failed', 'events.dlq');
    } else if (body.payment === 'decline') {
      order.payment_status = 'declined';
      emit(order, 'payment.declined', 'inventory.commands');
      release(order, 'payment_declined');
    } else approve(order);
    return order;
  }

  window.eventFlowDemo = (path, body, key) => {
    const {pathname, searchParams: query} = new URL(path, location.href);
    if (pathname === '/dashboard') return {
      stock, total: orders.length, confirmed: orders.filter(o => o.status === 'confirmed').length,
      processed: events.filter(e => e.processed_at && e.kind !== 'delivery.failed').length,
      failures: failures.length, replays, queued: 0, feed: events.slice(0, 30)
    };
    if (pathname === '/admin/failures') return failures.slice();
    if (pathname === '/orders') {
      if (body) return checkout(body, key);
      const offset = Number(query.get('offset'));
      if (query.has('sale')) return orders.filter(o => o.sale === query.get('sale'));
      return orders.filter(o => o.id.startsWith((query.get('search') || '').toLowerCase()) &&
        (!query.get('status') || query.get('status') === o.status)).slice(offset, offset + 25);
    }
    const parts = pathname.split('/');
    if (parts[1] === 'admin' && parts[4] === 'replay') {
      const i = failures.findIndex(f => f.event_id === parts[3]);
      if (i < 0) throw new Error('This delivery has already been replayed.');
      const [failure] = failures.splice(i, 1);
      const order = orders.find(o => o.id === failure.order_id);
      events.find(e => e.id === failure.event_id).processed_at = now();
      replays++;
      order.failed = false;
      approve(order);
      return order;
    }
    const order = orders.find(o => o.id === parts[2]);
    if (!order) throw new Error('Order unavailable in this demo.');
    if (parts[3] === 'events') return events.filter(e => e.entity === order.id && e.kind !== 'delivery.failed').reverse();
    if (parts[3] === 'cancel' && order.status === 'confirmed') {
      emit(order, 'refund.requested', 'payments.commands');
      order.payment_status = 'refunded';
      emit(order, 'payment.refunded', 'inventory.commands');
      release(order, 'customer_cancelled');
    }
    return order;
  };
})();
