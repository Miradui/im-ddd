// Idempotent initialization for MongoDB im_message database (Messaging bounded context).
// Aligns with docs/architecture/04-protocol-and-storage.md section 4.1.

const imDb = db.getSiblingDB("im_message");

function ensureCollection(database, name) {
  const existing = database.getCollectionNames();
  if (!existing.includes(name)) {
    database.createCollection(name);
    print(`[mongo] created collection: ${name}`);
  } else {
    print(`[mongo] collection exists: ${name}`);
  }
}

// 1. messages collection & indexes
ensureCollection(imDb, "messages");

imDb.messages.createIndex(
  { conversation_id: 1, seq: 1 },
  { name: "uk_conv_seq", unique: true }
);

imDb.messages.createIndex(
  { sender_id: 1, client_msg_id: 1 },
  { name: "uk_sender_client_msg", unique: true }
);

imDb.messages.createIndex(
  { created_at: 1 },
  { name: "idx_created_at" }
);

// 2. outbox_events collection & indexes
// status: 0=PENDING, 1=PROCESSING, 2=SENT, 3=FAILED
ensureCollection(imDb, "outbox_events");

imDb.outbox_events.createIndex(
  { status: 1, locked_until: 1, created_at: 1 },
  { name: "idx_outbox_poll" }
);

// Partial TTL index: auto-clean SENT (status=2) documents 7 days (604800s) after sent_at.
imDb.outbox_events.createIndex(
  { sent_at: 1 },
  {
    name: "ttl_outbox_sent_at",
    expireAfterSeconds: 604800,
    partialFilterExpression: {
      status: 2,
      sent_at: { $type: "date" }
    }
  }
);

// 3. conversation_seq_segments collection (Leaf-Segment dual-buffer sequence allocator)
// Document schema: { _id: conversation_id, max_allocated_seq: NumberLong, step: NumberLong, updated_at: Date }
ensureCollection(imDb, "conversation_seq_segments");

print("[mongo] messages indexes: " + JSON.stringify(imDb.messages.getIndexes().map((i) => i.name)));
print("[mongo] outbox_events indexes: " + JSON.stringify(imDb.outbox_events.getIndexes().map((i) => i.name)));
print("[mongo] conversation_seq_segments ready");
