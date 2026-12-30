---
title: Performance & database setup
description: Which database, which settings, which patterns in code.
sidebar:
  order: 10
---

## Which database

**PostgreSQL** is many times faster per processor core. In our measurements with
up to 5,000 concurrent clients, one server with two cores handled about five times
as much as a YugabyteDB cluster of five such servers on the same machine. The
number of clients does not change that: once a server is saturated, only the
waiting time grows. With a one-second pause between two calls, PostgreSQL served
10,000 clients (median 1.4 ms), the cluster 2,000 (15 ms).

**YugabyteDB** pays off when the failure of a server must go unnoticed or when
data has to stay in certain regions. If a node fails, work stalls for a few
seconds and then continues. In return, three nodes agree on every change. Another
node only adds throughput on hardware of its own.

## PostgreSQL

The factory settings suit very small machines with a hard disk. For a server with
2 GB of memory and an SSD:

```ini
shared_buffers = 512MB          # a quarter of the memory
effective_cache_size = 1400MB   # about three quarters
random_page_cost = 1.1          # SSD
max_wal_size = 4GB
min_wal_size = 1GB
checkpoint_timeout = 15min
work_mem = 8MB
max_connections = 200           # at least instances × (pool_max_conns + 2)
```

For us this gained 13% on reads, 14% on inserts and 36% on updates. Larger
machines get proportionally more. WAL compression, `io_uring`, other sync methods
and XFS instead of ext4 made no measurable difference.

- **Same machine:** connect through the Unix socket
  (`host=/var/run/postgresql`). It needs no TLS, which cost a third of the read
  throughput here. Across a network, keep TLS on; there it was a fifth.
- **`synchronous_commit = off`** almost doubles write throughput. After a crash up
  to a second of confirmed changes is missing, the database itself stays intact.
  Turn it on only if that is acceptable.
- **Connections:** on two cores, about 60 connections across all instances were
  fastest; more slows things down. The rest is better off waiting in the pool. Allow at
  least two per instance: a rebuild keeps one of them busy. On top of that, each
  instance has two connections for the tenant registry.

## YugabyteDB

**Colocate small tables.** If a table, its index and a referenced table live in
different tablets, every insert becomes a distributed transaction with about 50
network calls. In a colocated database all tables share one tablet:

```sql
CREATE DATABASE app WITH COLOCATION = true;
```

This gained 37% on inserts. Paging through whole tables (migration,
`SealExisting`, `VerifyIntegrity`) becomes fast as well: without colocation the
primary key is distributed by hash and every page reads the entire table.
Colocation is not suited to tables that outgrow one node. Partitions with an
`orm.Placement` are always created separately by ORM++, so that they stay in their
region.

**Settings.** If you start `yb-tserver` and `yb-master` yourself instead of using
`yugabyted`, set what `yugabyted` turns on by itself:

```
--use_memory_defaults_optimized_for_ysql=true
--ysql_pg_conf_csv=yb_enable_cbo=on
--ysql_enable_auto_analyze=true
--yb_enable_read_committed_isolation=true
```

The vendor also recommends transparent huge pages (`always`) and XFS with `noatime`
for the data directory. For single short accesses the flags and huge pages made no
measurable difference; the optimizer matters for queries across several tables.

**All copies at one site?** Then also set `--durable_wal_write=true` for both
`yb-tserver` and `yb-master`. By default YugabyteDB confirms a change before it is
on disk and catches up as much as a second later. If all copies lose power at the
same time, confirmed changes may be missing otherwise. This applies to a cluster in
one data center and to every region with an `orm.Placement` whose copies share one
zone. For us the flag cost about 30% of the throughput, and a single insert took 23
instead of 7 ms.

- **List all nodes in the DSN**, otherwise a single one serves every connection.
- **Distributed tables start with one tablet** and split only from 128 MB on. Until
  then only one node works on them.
- **The built-in connection manager** adds a hop (about 10%). It helps only when
  very many processes hold connections of their own.

## Indexes

ORM++ puts the tenant first in every index, because every query asks for it first.
Reference columns (`ref`) get an index of their own; otherwise deleting the target
reads the whole table.

| Query | Before | After |
|---|---|---|
| List of one tenant, PostgreSQL, 1 million rows | 48 ms | 2.8 ms |
| List of one tenant, YugabyteDB, 200,000 rows | 101 ms | 8.9 ms |
| Delete a target with `ondelete=cascade`, PostgreSQL | 34 ms | 0.1 ms |

- **`index` and `orm.Index`** only for fields you filter or sort by: every index
  makes writes more expensive, on YugabyteDB by up to 20%.
- **Order:** first the fields compared with `Eq`, then the field you sort by.
- **Search as you type:** `prefix` and `orm.Prefix`. On YugabyteDB with 200,000 rows
  it took 3 ms instead of 236 ms with `Like`.

**Rebuilding while in use.** When the shape of an index changes, ORM++ rebuilds it in
the background after the start, once no older release is running any more. PostgreSQL
took three seconds for three indexes on a million rows, with no measurable effect on
running requests. YugabyteDB took a good minute for four indexes on a table with
100,000 rows partitioned by region; single requests took up to a second meanwhile.
Long transactions hold the rebuild up there. `Health().Indexes` shows the state.

## In code

| Instead of | Better | Gain |
|---|---|---|
| `Insert` in a loop | `InsertMany` | 30 times |
| `Get` and `Update` per row | `Query(ctx).Where(…).UpdateSet(…)` | one statement |
| `Get` in a loop | `Where(orm.In("ID", ids...))` | one statement |
| unbounded lists | `Limit` and an index on filter and sort order | — |

`orm.Verified` costs one extra query for `Update` and `Upsert`, none for `Insert`
and `Get`.

## Measure it yourself

`examples/load` lets thousands of clients read and write at the same time,
`examples/bench` measures single operations. Both belong on a machine of their own,
not on the database server.
