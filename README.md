# KV on RDB

A sharded key-value store built on MySQL with read replicas.

## Architecture

### Sharding
- Two shards split alphabetically: keys a-m route to shard one, n-z to shard two
- Each shard has a primary database for writes and a replica database for reads

### Replication
- Writes (upsert, delete) execute on primary databases only
- Reads (get, getall) execute on replica databases by default
- Background worker periodically syncs data from primary to replica tables
- Replication frequency: configurable interval (default every 30 seconds)

### TTL and Expiration
- Keys have time-to-live via `expired_at` Unix timestamp
- Soft delete sets `expired_at = -1`
- Background garbage collector permanently removes expired/deleted keys from primary databases
- Replicas inherit deletions through periodic sync

## Components

### Databases
- `kv_sharding_one` (primary) and `kv_sharding_one_replica` (replica)
- `kv_sharding_two` (primary) and `kv_sharding_two_replica` (replica)

### Tables
- `key_value` table in each database with columns: `dbkey`, `dbvalue`, `expired_at`
- `key_value_replica` table in each replica database

### Operations
- **Upsert**: Insert or update key-value pair with TTL
- **Delete**: Soft delete by marking expired
- **Get**: Retrieve single key from replica
- **GetAll**: Retrieve all active keys from both replicas
- **StartGC**: Launch background garbage collector
- **StartReplication**: Launch background sync worker

## Implementation Notes

- Shard routing based on first character of lowercased key
- Replica lag depends on sync interval and data volume
- No automatic failover from replica to primary on read errors
- Connection pooling handled by `database/sql` package
