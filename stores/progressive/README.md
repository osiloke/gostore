# Progressive Migration Store

The `ProgressiveMigrationStore` is a Go package that progressively migrates data from a primary store to a secondary store during live, zero-downtime migrations.

## Architecture

The `ProgressiveMigrationStore` wraps three `common.ObjectStore` instances:

*   **Primary Store**: The existing source of truth.
*   **Secondary Store**: The destination data store.
*   **Metadata Store**: A separate key-value store tracking partition status (`migration_status`) and failed secondary writes (`reconciliation_queue`).

### Partitioning

The store is configured with a `PartitionFunc`:

```go
type PartitionFunc func(store, key string) string
```

When `partitioner` is `nil`, `progressive.TablePartitioner` is used by default, returning the `store` (table) name so point reads (`Get`) and table-scoped reads (`All`, `FilterGetAll`, `Since`, etc.) always resolve to the same partition ID.

### Migration State

The `MetadataStore` tracks `PartitionMetadata` per `partitionID`:

*   `NotMigrated`: Default state. No data has been migrated for this partition.
*   `MigrationInProgress`: A worker is actively copying this partition. Includes `UpdatedAt` heartbeat/lease tracking so stale runs can be recovered after `leaseTimeout` (default 5 minutes).
*   `Migrated`: The partition has been copied, concurrent mutations drained, reconciliation queue cleared, and document counts validated.
*   `MigrationFailed`: The last attempt failed with `LastError` and preserved `LastMigratedKey`. Retried after `retryCooldown` (default 30 seconds).

### Read Path (On-Demand Migration)

When a read is received:

1.  The `partitionID` is computed via `partitioner(store, key)` (with `key == ""` for table-level reads).
2.  `MetadataStore` is checked for the partition's status.
3.  If `Migrated`, the request is served from `SecondaryStore`.
4.  Otherwise, the request is served from `PrimaryStore`. If the partition is `NotMigrated`, `MigrationFailed` past cooldown, or stale `MigrationInProgress`, a deduplicated migration job is enqueued non-blockingly.

### Write Path (Dual-Write & Reconciliation)

All write operations (`Save`, `SaveAll`, `Update`, `Replace`, `Delete`, `Batch*`, `FilterUpdate`, `FilterReplace`, `FilterDelete`, `BatchFilterDelete`, and TX write methods) write to `PrimaryStore` first, then `SecondaryStore`.

*   The call fails only if the write to `PrimaryStore` fails.
*   If the write to `SecondaryStore` fails, the error is logged and a `ReconciliationEntry` is persisted to `reconciliation_queue` in `MetadataStore`.
*   Running `go store.StartReconciler(ctx)` replays queued entries from `PrimaryStore` to `SecondaryStore`.
*   While a partition is migrating, an in-memory mutation tracker prevents stale cursor snapshots from overwriting concurrent updates or resurrecting concurrent deletes.

### Background Backfill

Call `go store.StartBackfill(ctx)` to enqueue eligible partitions (`NotMigrated`, `MigrationFailed` past cooldown, and stale `MigrationInProgress`) already tracked in `migration_status`.

### Clean Shutdown

`Close()` cancels background loops, stops accepting new migration triggers, drains active migration jobs in the worker pool, and only then closes `primary`, `secondary`, and `metadata`.

## Usage

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/osiloke/gostore/common"
	"github.com/osiloke/gostore/stores/memory"
	"github.com/osiloke/gostore/stores/progressive"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	primary := memory.NewMemoryStore()
	secondary := memory.NewMemoryStore()
	metadata := memory.NewMemoryStore()

	store := progressive.New(
		primary,
		secondary,
		metadata,
		progressive.TablePartitioner,
		common.Logger("example"),
		100, // batchSize
		4,   // numWorkers
	)
	defer store.Close()

	go store.StartBackfill(ctx)
	go store.StartReconciler(ctx)

	_, _ = store.Save("a-key", "users", map[string]interface{}{"id": "a-key", "data": "somedata"})

	var dst any
	_ = store.Get("a-key", "users", &dst)
	fmt.Println(dst)

	time.Sleep(100 * time.Millisecond)
}
```
