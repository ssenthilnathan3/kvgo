# kvgo

A small distributed key-value store written in Go. It uses Raft for leader election and majority-committed writes, gRPC for node-to-node communication, and a snapshot plus write-ahead log for local durability.

## Properties

- Only the current leader accepts writes.
- PUT and DELETE return success only after a majority commits the Raft entry.
- Raft term, vote, log, commit index, and applied index survive restarts.
- State-machine mutations are written and synced to the WAL before becoming visible.
- Snapshots are atomically replaced and include store term/index metadata.
- Cluster traffic can use mutual TLS.
- Plaintext services are restricted to loopback unless explicitly overridden.

GET requests read the receiving node's local committed state. Send reads to the leader when linearizable read semantics are required.

## Requirements

- Go 1.25.7 or newer
- Three free HTTP ports and three free gRPC ports for the default configuration

## Run a local cluster

The default [`seeds.json`](seeds.json) binds all services to loopback.

```sh
go build -o kvgo ./cmd/server

mkdir -p /tmp/kvgo/{node1,node2,node3}
for node in node1 node2 node3; do
  cp seeds.json "/tmp/kvgo/$node/"
  (
    cd "/tmp/kvgo/$node"
    NODE_ID="$node" \
    KVGO_DATA_DIR="/tmp/kvgo/$node/data" \
    /path/to/kvgo
  ) &
done
```

After election, one node accepts writes and followers return HTTP `409`:

```sh
curl -X POST http://127.0.0.1:8080/keys \
  -H 'Content-Type: application/json' \
  -d '{"hello":"world"}'

curl http://127.0.0.1:8080/keys/hello
curl -X DELETE http://127.0.0.1:8080/keys/hello
```

If a write returns `409`, retry it against another configured HTTP port.

## API

### Create or update keys

```http
POST /keys
Content-Type: application/json

{"key":"value"}
```

A request may contain multiple keys, though each key is committed as an independent Raft entry.

### Read a key

```http
GET /keys/:key
```

### Delete a key

```http
DELETE /keys/:key
```

## Configuration

| Variable | Purpose | Default |
| --- | --- | --- |
| `NODE_ID` | Node ID from the seed file | required |
| `KVGO_SEEDS_FILE` | Cluster seed configuration | `seeds.json` |
| `KVGO_DATA_DIR` | Snapshot, WAL, and Raft-state directory | current directory |
| `KVGO_API_TOKEN` | Bearer token required by the HTTP API | unset on loopback |
| `KVGO_TLS_CERT` | Node certificate used by HTTPS and gRPC mTLS | unset |
| `KVGO_TLS_KEY` | Private key for the node certificate | unset |
| `KVGO_TLS_CA` | CA used to verify cluster peers | unset |
| `KVGO_ALLOW_INSECURE_NETWORK` | Set to `1` to permit plaintext non-loopback binding | unset |

The TLS certificate, key, and CA variables must be configured together. Certificates need subject alternative names matching the hosts in `seeds.json`. gRPC requires peer certificates signed by the configured CA.

When `KVGO_API_TOKEN` is set, send:

```http
Authorization: Bearer <token>
```

## Persistence

Each node stores these files under `KVGO_DATA_DIR`:

- `data.json` — atomic state snapshot
- `wal.log` — synced JSON-lines state-machine WAL
- `raft-state.json` — atomically persisted Raft state

The WAL reader remains compatible with the project's earlier tab-delimited WAL format. A checkpoint holds the store write lock while saving the snapshot and clearing represented WAL records, preventing truncation races.

## Development

```sh
make test
make test-race
make vet
```

The test suite includes elections, majority commits, replicated deletes, network partitions, restart persistence, WAL failures, escaped records, and concurrent checkpoints.

## Current scope

This is an educational implementation rather than a production database. Raft log compaction and snapshot transfer to newly joining or long-offline nodes are not implemented yet. Cluster membership is static and comes from the seed file.
