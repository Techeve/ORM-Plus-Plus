---
title: Event sourcing
description: Aggregates, append, history/time travel, reactors, upcasters, snapshots.
sidebar:
  order: 3
---

An ES model consists of: the state (a struct embedding `orm.Aggregate`), the
event payloads, and exactly one mandatory `Apply` function.

```go
type DNSZone struct {
	orm.Aggregate   // brings ID/Version/Load/History/…

	Name    string   `orm:"index,unique"`
	Records []Record `orm:"json"`
	Status  string   `orm:"index"`
}

// Event payloads: pure data structs, only the delta.
type ZoneCreated struct{ Name string }
type RecordAdded struct{ Record Record }
type ZoneDeleted struct{}

// The developer's only duty — pure function, no DB access.
// It is projection, rebuild AND snapshot logic in one.
func (z *DNSZone) Apply(e orm.Event) error {
	switch ev := e.Payload.(type) {
	case ZoneCreated:  z.Name, z.Status = ev.Name, "active"
	case RecordAdded:  z.Records = append(z.Records, ev.Record)
	case ZoneDeleted:  z.Status = "deleted"
	}
	return nil
}
```

Register with event names; the full CloudEvents type is
`EventTypePrefix + Name + ".v" + Version`, e.g. `de.techeve.dns.zone.record_added.v1`:

```go
orm.Register[DNSZone](db, orm.EventSourced(),
	orm.Events(
		orm.E[ZoneCreated]("zone.created"),
		orm.E[RecordAdded]("zone.record_added"),
		orm.E[ZoneDeleted]("zone.deleted"),
	),
	orm.SnapshotEvery(200),
)
```

Without `orm.EventTypePrefix` the prefix is the package path of the model. Once
events are stored, it belongs to them: if it no longer matches (another
`EventTypePrefix`, model in another Go package), `Migrate` fails with
`ErrUnknownEventType` and names the old prefix. `EventTypePrefix` applies to all
models. Do not change event names either.

## Writing: append

```go
zone := orm.New[DNSZone](db)                        // creates ID (UUIDv7)
pos, err := zone.Append(ctx, ZoneCreated{Name: "example.org"})

zone, err := orm.Load[DNSZone](ctx, db, zoneID)     // existing aggregate
pos, err = zone.Append(ctx, RecordAdded{Record: rec})
```

`Append` appends events **atomically** and implicitly expects the loaded
aggregate version — if someone came in between: `ErrVersionConflict` (then
`Refresh` + retry). This also applies if the log has become shorter, empty or
replaced in the meantime. `Append` also writes the read-model row **in the same
transaction**: from the commit on, every `Query` on every node sees the new
state without waiting for a worker. Every `Append` then triggers the chain:
built-in projection (catches up, forward only) → `OnEvent` reactors →
`Watch` streams.

- A `unique` value already taken is `ErrUniqueConflict`.
- On writing, `Apply` receives the stored payload, the same as on reading: fields
  with `json:"-"` and unexported fields are empty.
- If an `Append` sets or changes a `ref` field, the target must exist in the same
  tenant (`ErrInvalidReference`). `ondelete` affects such fields in the read
  model only, the event log stays unchanged.
- `required` applies on the first `Append` and when an `Append` empties the
  field, `enum` to changed values. Values from old events stay as they are.
- If an `Append` fails inside a `Tx`, nothing of it remains and the `Tx` stays
  usable.

## Many writers

Appends to different aggregates may run at the same time. On PostgreSQL and
YugabyteDB, ORM++ writes all appends that arrive while a transaction is running
together in the next one; a single append does not wait. This applies per app
instance and region. If the shared transaction has to wait more than one second
for a lock, ORM++ writes the affected append on its own; it then waits as long as
the context allows. Appends inside your own `Tx` are written one by one and
keep the region busy until it ends, so do no lengthy work there.

If the context expires while an append is already on its way, it may still end up
in the log, as with a lost connection. The object reloads itself before the next
`Append`.

## Reading: state, history, time travel

```go
zone, err := orm.Load[DNSZone](ctx, db, zoneID)  // from the read model (fast)

// Read-your-writes: wait for your own write position. For a position from
// your own Append this returns immediately — the row is already there.
zone, err = orm.Load[DNSZone](ctx, db, zoneID, orm.WaitFor(pos, 2*time.Second))

old, err := zone.AtVersion(ctx, 42)   // state after event 42
old, err  = zone.AtTime(ctx, ts)      // state at a point in time
                                      // AtVersion below 1 ⇒ ErrNotFound

for ev, err := range zone.History(ctx) {  // event stream (audit) as CloudEvents
	fmt.Println(ev.Sequence, ev.Type, ev.Time, ev.Data)
}
```

## Reactors & live streams

**`OnEvent` — the reliable path.** Persistent, at-least-once, checkpointed,
lease-coordinated, rebuildable — for derived read views, search indexes,
notification fan-out. Handlers must be **idempotent** and safe for concurrent
calls: with several regions each one delivers its own events, in order only
within the region. An invalid pattern makes `StartWorkers` fail. A panic in the
handler becomes an error, the checkpoint stays. Matching reactors also receive
event types this instance does not declare.

A reactor gets several events in one transaction, each with a savepoint of its
own. If one fails, those before it stay delivered and the checkpoint stops before
it. Handlers therefore read and write through the `tx` passed to them: otherwise
they do not see what earlier events of the same group have written.

```go
orm.OnEvent[DNSZone](db, "zone.*",
	func(ctx context.Context, ce orm.CloudEvent, tx orm.Tx) error {
		return updateZoneDashboardView(ctx, tx, ce)   // runs transactionally
	},
)
```

**`Watch` — the fast path.** Ephemeral live notification to connected clients
(SSE/WebSocket). `Watch` filters tenant and home region before the buffer; a
receiver that reads too slowly loses events.

## Rebuild

`orm.RebuildProjection[DNSZone](ctx, db)` rebuilds the read model, for example
after a change to `Apply`. An aggregate that cannot be folded does not hold up
the others; the call returns the errors collected.

## Upcasters (event schema versions)

Events are immutable. When a format changes, a new version is registered and
an upcaster transforms old events **on read**:

```go
orm.Upcast(db, "zone.record_added", 1,
	func(old RecordAddedV1) (RecordAdded, error) {
		return RecordAdded{Record: old.Entry}, nil
	},
)
```

An upcaster hangs on the event name only. `Migrate` rejects the same version
registered twice: names with upcasters must be unique across all models.
`Import` accepts older versions if their chain is complete.

## Snapshots

Snapshots are created automatically per model policy (`SnapshotEvery`),
asynchronously, never in the write path. `Load` folds snapshot + remaining
events transparently. If an event is missing there and in the archive, `Load`
returns an error instead of a truncated state.

Fields of the model with `json:"-"` are kept in snapshots and exports; with your
own `SnapshotMarshal` the app is responsible for them. If the default snapshot
would lose state (unexported fields, `json:"-"` in nested types, or interface
fields such as `any`), ORM++ takes no snapshots for that model, archives nothing
and warns once with the field names. It then loads from log and archive.
`SnapshotMarshal` and `SnapshotUnmarshal` lift this.

The default snapshot carries a mark of the model's shape. If the shape changes
(field added, removed, renamed, another type), ORM++ loads the aggregate from log
and archive until a new snapshot is taken. Snapshots up to v1.6.0 carry no mark;
they count as long as the model knows all their fields. After a change to
`Apply`, [`RebuildProjection`](#rebuild) remains the way.

A worker run takes at most 200 aggregates and continues with the next run. Each
aggregate has 10 s for projection, snapshot and archive. If that is not enough or
it fails, it is skipped, reported in the log and retried at growing intervals of
up to one hour. The others keep going.
