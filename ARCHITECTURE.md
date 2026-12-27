# EventFlow architecture

The [system diagram](README.md#architecture) shows the shared services. This sequence follows one purchase through the asynchronous workers. Each arrow between workers represents an event relayed through the PostgreSQL outbox and Kafka.

```mermaid
sequenceDiagram
    participant Buyer
    participant Gateway
    participant Inventory
    participant Payment
    participant Order
    participant Notification
    Buyer->>Gateway: POST /orders with idempotency key
    Gateway->>Gateway: Commit checkout and first event
    Gateway-->>Buyer: 202 Accepted
    Gateway-->>Inventory: order.created
    alt Stock unavailable
        Inventory-->>Order: inventory.rejected
        Order-->>Notification: order.cancelled
    else Stock reserved
        Inventory-->>Payment: inventory.reserved
        alt Authorized
            Payment-->>Order: payment.authorized
            Order-->>Notification: order.confirmed
        else Declined
            Payment-->>Inventory: payment.declined
            Inventory-->>Order: inventory.released
            Order-->>Notification: order.cancelled
        end
    end
```

A simulated timeout leaves stock reserved while payment processing retries. After quarantine, an administrator can replay the original event. A confirmed order can be refunded by requesting cancellation, which starts a separate compensation sequence.

## Decisions

### ADR 001 · Persist before publishing · Accepted

**Problem.** A crash between a database commit and Kafka publication could lose work.

**Choice.** [Save](internal/flow/events.go) the state, event history and outbox entry together. The [relay](internal/flow/broker.go) waits for Kafka acknowledgements before removing entries.

**Cost.** A relay restart can duplicate publication. Workers claim the event ID in the same transaction as their effects. Serializing relay batches limits throughput per project.

### ADR 002 · Compensate failed orders · Accepted

**Problem.** Stock must stay consistent across delayed payment decisions.

**Choice.** [Inventory](internal/flow/saga.go) reserves with a conditional SQL update. A payment decline or refund releases only a held reservation. Inventory keys use the SKU to group related commands.

**Cost.** A hot SKU concentrates work. Buyers can temporarily see pending orders. Operators must investigate unresolved timeouts.

### ADR 003 · Track each webhook destination independently · Accepted

**Problem.** Retrying a whole event after one receiver fails could trigger successful destinations again.

**Choice.** [Create a unique delivery per subscription and event](migrations/005.sql) when processing commits. The [publisher](internal/flow/webhook.go) claims a lease, signs the HTTP request and retains the delivery ID on replay.

**Cost.** An acknowledgement can be lost. Receivers must deduplicate delivery IDs. Each publisher limits concurrency to four target names per tenant and one in-flight request per name. Retries can arrive out of order.

### ADR 004 · Isolate project data by database · Accepted

**Problem.** Two projects may supply identical event IDs or product names.

**Choice.** [Select the project](internal/flow/tenant.go) from credentials and use separate databases, Kafka namespaces and Redis keys. The dashboard reads PostgreSQL snapshots after Redis change signals.

**Cost.** Every additional tenant needs pools and broker clients. Infrastructure and database credentials remain shared. The current deployment targets small tenant counts.
