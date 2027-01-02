package progressive

import (
	"errors"
	"reflect"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osiloke/gostore/common"
	mocks "github.com/osiloke/gostore/mocks"
	"github.com/osiloke/gostore/stores/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

// orderedMemoryStore wraps *memory.MemoryStore with deterministic key-ordered
// AllCursor and inclusive-start Since (matching BadgerStore's cursor behavior).
type orderedMemoryStore struct {
	*memory.MemoryStore
	mu          sync.Mutex
	failSaveKey map[string]error
	failDelKey  map[string]error
	failNextBat error
}

func newOrderedMemoryStore() *orderedMemoryStore {
	return &orderedMemoryStore{
		MemoryStore: memory.NewMemoryStore(),
		failSaveKey: make(map[string]error),
		failDelKey:  make(map[string]error),
	}
}

type sliceRows struct {
	items []interface{}
	idx   int
}

func (r *sliceRows) Next(dst interface{}) (bool, error) {
	if r.idx >= len(r.items) {
		return false, common.ErrEOF
	}
	item := r.items[r.idx]
	r.idx++
	reflect.ValueOf(dst).Elem().Set(reflect.ValueOf(item))
	return true, nil
}

func (r *sliceRows) NextRaw() ([]byte, bool) { return nil, false }
func (r *sliceRows) Close()                  {}
func (r *sliceRows) LastError() error        { return nil }

func (s *orderedMemoryStore) sortedEntries(store string) ([]string, []interface{}) {
	rows, err := s.MemoryStore.AllCursor(store)
	if err != nil {
		return nil, nil
	}
	defer rows.Close()
	byID := make(map[string]map[string]interface{})
	for {
		var entry map[string]interface{}
		ok, err := rows.Next(&entry)
		if err != nil || !ok {
			break
		}
		if id, ok := entry["id"].(string); ok {
			cp := make(map[string]interface{}, len(entry))
			for k, v := range entry {
				cp[k] = v
			}
			byID[id] = cp
		}
	}
	keys := make([]string, 0, len(byID))
	for k := range byID {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]interface{}, 0, len(keys))
	for _, k := range keys {
		out = append(out, byID[k])
	}
	return keys, out
}

func (s *orderedMemoryStore) AllCursor(store string) (common.ObjectRows, error) {
	_, items := s.sortedEntries(store)
	return &sliceRows{items: items}, nil
}

// Since matches BadgerStore semantics: seeks to id inclusively and returns up to count items.
func (s *orderedMemoryStore) Since(id string, count int, skip int, store string) (common.ObjectRows, error) {
	keys, items := s.sortedEntries(store)
	out := make([]interface{}, 0)
	skipped := 0
	for i, k := range keys {
		if k < id {
			continue
		}
		if skipped < skip {
			skipped++
			continue
		}
		out = append(out, items[i])
		if count > 0 && len(out) >= count {
			break
		}
	}
	return &sliceRows{items: out}, nil
}

func (s *orderedMemoryStore) Save(key, store string, src interface{}) (string, error) {
	s.mu.Lock()
	err := s.failSaveKey[key]
	s.mu.Unlock()
	if err != nil {
		return "", err
	}
	return s.MemoryStore.Save(key, store, src)
}

func (s *orderedMemoryStore) Delete(key, store string) error {
	s.mu.Lock()
	err := s.failDelKey[key]
	s.mu.Unlock()
	if err != nil {
		return err
	}
	return s.MemoryStore.Delete(key, store)
}

func (s *orderedMemoryStore) BatchInsert(data []interface{}, store string, opts common.ObjectStoreOptions) ([]string, error) {
	s.mu.Lock()
	err := s.failNextBat
	s.failNextBat = nil
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return s.MemoryStore.BatchInsert(data, store, opts)
}

func waitDone(t *testing.T, ch <-chan bool) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for migration to complete")
	}
}

func TestNew(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	primary := mocks.NewMockObjectStore(ctrl)
	secondary := mocks.NewMockObjectStore(ctrl)
	metadata := mocks.NewMockObjectStore(ctrl)
	logger := common.Logger("test")

	primary.EXPECT().Close()
	secondary.EXPECT().Close()
	metadata.EXPECT().Close()

	store := New(primary, secondary, metadata, nil, logger, 10, 5)
	defer store.Close()

	assert.NotNil(t, store)
	assert.Equal(t, primary, store.primary)
	assert.Equal(t, secondary, store.secondary)
	assert.Equal(t, metadata, store.metadata)
	assert.NotNil(t, store.partitioner)
	assert.Equal(t, "users", store.partitioner("users", "k1"))
	assert.Equal(t, logger, store.logger)
}

func TestGet_OnDemandMigration(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	primaryData := map[string]interface{}{"key1": map[string]interface{}{"id": "key1", "data": "somedata"}}
	secondaryData := make(map[string]interface{})

	primary := mocks.NewMockObjectStore(ctrl)
	secondary := mocks.NewMockObjectStore(ctrl)
	metadata := memory.NewMemoryStore()
	logger := common.Logger("test")
	tableName := "partition1"

	store := New(primary, secondary, metadata, TablePartitioner, logger, 10, 5)
	defer store.Close()

	done := make(chan bool, 1)
	store.migrationJobHook = func(job *migrationJob) {
		job.done = done
	}

	primary.EXPECT().Close()
	secondary.EXPECT().Close()

	primary.EXPECT().Get("key1", tableName, gomock.Any()).DoAndReturn(func(key, store string, dst any) error {
		if val, ok := primaryData[key]; ok {
			reflect.ValueOf(dst).Elem().Set(reflect.ValueOf(val))
			return nil
		}
		return common.ErrNotFound
	})

	rows := mocks.NewMockObjectRows(ctrl)
	primary.EXPECT().AllCursor(tableName).Return(rows, nil)
	gomock.InOrder(
		rows.EXPECT().Next(gomock.Any()).SetArg(0, primaryData["key1"]).Return(true, nil),
		rows.EXPECT().Next(gomock.Any()).Return(false, nil),
	)
	rows.EXPECT().Close().Return()

	secondary.EXPECT().BatchInsert(gomock.Any(), tableName, nil).DoAndReturn(func(data []interface{}, store string, opts common.ObjectStoreOptions) ([]string, error) {
		var ids []string
		for _, item := range data {
			d := item.(map[string]interface{})
			id := d["id"].(string)
			secondaryData[id] = d
			ids = append(ids, id)
		}
		return ids, nil
	})

	primary.EXPECT().FilterCount(map[string]interface{}{}, tableName, nil).Return(int64(1), nil)
	secondary.EXPECT().FilterCount(map[string]interface{}{}, tableName, nil).Return(int64(1), nil)

	var dst any
	err := store.Get("key1", tableName, &dst)
	require.NoError(t, err)
	assert.Equal(t, "somedata", dst.(map[string]interface{})["data"])

	waitDone(t, done)

	var meta PartitionMetadata
	err = metadata.Get(tableName, migrationStatusTable, &meta)
	require.NoError(t, err)
	assert.Equal(t, Migrated, meta.Status)
	assert.Equal(t, tableName, meta.Store)
	assert.Equal(t, primaryData, secondaryData)
}

func TestGet_Migrated(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	primary := mocks.NewMockObjectStore(ctrl)
	secondary := mocks.NewMockObjectStore(ctrl)
	metadata := mocks.NewMockObjectStore(ctrl)
	logger := common.Logger("test")

	store := New(primary, secondary, metadata, func(store, key string) string {
		return store
	}, logger, 10, 5)
	primary.EXPECT().Close()
	secondary.EXPECT().Close()
	metadata.EXPECT().Close()
	defer store.Close()

	metadata.EXPECT().Get("store1", migrationStatusTable, gomock.Any()).SetArg(2, PartitionMetadata{
		ID:     "store1",
		Store:  "store1",
		Status: Migrated,
	}).Return(nil)

	secondary.EXPECT().Get("key1", "store1", gomock.Any()).Return(nil)

	var dst any
	err := store.Get("key1", "store1", &dst)
	assert.NoError(t, err)
}

func TestSave_DualWrite(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	primary := mocks.NewMockObjectStore(ctrl)
	secondary := mocks.NewMockObjectStore(ctrl)
	metadata := mocks.NewMockObjectStore(ctrl)
	logger := common.Logger("test")

	store := New(primary, secondary, metadata, TablePartitioner, logger, 10, 5)
	primary.EXPECT().Close()
	secondary.EXPECT().Close()
	metadata.EXPECT().Close()
	defer store.Close()

	primary.EXPECT().Save("key1", "store1", "data").Return("key1", nil)
	secondary.EXPECT().Save("key1", "store1", "data").Return("key1", nil)

	_, err := store.Save("key1", "store1", "data")
	assert.NoError(t, err)
}

func TestReplace_DualWrite(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	primary := mocks.NewMockObjectStore(ctrl)
	secondary := mocks.NewMockObjectStore(ctrl)
	metadata := mocks.NewMockObjectStore(ctrl)
	logger := common.Logger("test")

	store := New(primary, secondary, metadata, TablePartitioner, logger, 10, 5)
	primary.EXPECT().Close()
	secondary.EXPECT().Close()
	metadata.EXPECT().Close()
	defer store.Close()

	primary.EXPECT().Replace("key1", "store1", "data").Return(nil)
	secondary.EXPECT().Replace("key1", "store1", "data").Return(nil)

	err := store.Replace("key1", "store1", "data")
	assert.NoError(t, err)
}

func TestFilterUpdate_DualWrite(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	primary := mocks.NewMockObjectStore(ctrl)
	secondary := mocks.NewMockObjectStore(ctrl)
	metadata := mocks.NewMockObjectStore(ctrl)
	logger := common.Logger("test")

	store := New(primary, secondary, metadata, TablePartitioner, logger, 10, 5)
	primary.EXPECT().Close()
	secondary.EXPECT().Close()
	metadata.EXPECT().Close()
	defer store.Close()

	filter := map[string]interface{}{"field": "value"}
	var opts common.ObjectStoreOptions

	primary.EXPECT().FilterUpdate(filter, "data", "store1", opts).Return(nil)
	secondary.EXPECT().FilterUpdate(filter, "data", "store1", opts).Return(nil)

	err := store.FilterUpdate(filter, "data", "store1", opts)
	assert.NoError(t, err)
}

func TestFilterReplace_DualWrite(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	primary := mocks.NewMockObjectStore(ctrl)
	secondary := mocks.NewMockObjectStore(ctrl)
	metadata := mocks.NewMockObjectStore(ctrl)
	logger := common.Logger("test")

	store := New(primary, secondary, metadata, TablePartitioner, logger, 10, 5)
	primary.EXPECT().Close()
	secondary.EXPECT().Close()
	metadata.EXPECT().Close()
	defer store.Close()

	filter := map[string]interface{}{"field": "value"}
	var opts common.ObjectStoreOptions

	primary.EXPECT().FilterReplace(filter, "data", "store1", opts).Return(nil)
	secondary.EXPECT().FilterReplace(filter, "data", "store1", opts).Return(nil)

	err := store.FilterReplace(filter, "data", "store1", opts)
	assert.NoError(t, err)
}

func TestFilterDelete_DualWrite(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	primary := mocks.NewMockObjectStore(ctrl)
	secondary := mocks.NewMockObjectStore(ctrl)
	metadata := mocks.NewMockObjectStore(ctrl)
	logger := common.Logger("test")

	store := New(primary, secondary, metadata, TablePartitioner, logger, 10, 5)
	primary.EXPECT().Close()
	secondary.EXPECT().Close()
	metadata.EXPECT().Close()
	defer store.Close()

	filter := map[string]interface{}{"field": "value"}
	var opts common.ObjectStoreOptions

	primary.EXPECT().FilterDelete(filter, "store1", opts).Return(nil)
	secondary.EXPECT().FilterDelete(filter, "store1", opts).Return(nil)

	err := store.FilterDelete(filter, "store1", opts)
	assert.NoError(t, err)
}

func TestBatchInsert_DualWrite(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	primary := mocks.NewMockObjectStore(ctrl)
	secondary := mocks.NewMockObjectStore(ctrl)
	metadata := mocks.NewMockObjectStore(ctrl)
	logger := common.Logger("test")

	store := New(primary, secondary, metadata, TablePartitioner, logger, 10, 5)
	primary.EXPECT().Close()
	secondary.EXPECT().Close()
	metadata.EXPECT().Close()
	defer store.Close()

	data := []any{
		map[string]interface{}{"id": "id1", "data": "data1"},
		map[string]interface{}{"id": "id2", "data": "data2"},
	}
	var opts common.ObjectStoreOptions
	ids := []string{"id1", "id2"}

	primary.EXPECT().BatchInsert(data, "store1", opts).Return(ids, nil)
	secondary.EXPECT().BatchInsert(data, "store1", opts).Return(ids, nil)

	returnedIDs, err := store.BatchInsert(data, "store1", opts)
	assert.NoError(t, err)
	assert.Equal(t, ids, returnedIDs)
}

func TestAll_Migrated(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	primary := mocks.NewMockObjectStore(ctrl)
	secondary := mocks.NewMockObjectStore(ctrl)
	metadata := mocks.NewMockObjectStore(ctrl)
	logger := common.Logger("test")

	store := New(primary, secondary, metadata, TablePartitioner, logger, 10, 5)
	primary.EXPECT().Close()
	secondary.EXPECT().Close()
	metadata.EXPECT().Close()
	defer store.Close()

	metadata.EXPECT().Get("partition1", migrationStatusTable, gomock.Any()).SetArg(2, PartitionMetadata{
		ID:     "partition1",
		Store:  "partition1",
		Status: Migrated,
	}).Return(nil)

	secondary.EXPECT().All(10, 0, "partition1").Return(nil, nil)

	_, err := store.All(10, 0, "partition1")
	assert.NoError(t, err)
}

func TestAllWithinRange_Migrated(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	primary := mocks.NewMockObjectStore(ctrl)
	secondary := mocks.NewMockObjectStore(ctrl)
	metadata := mocks.NewMockObjectStore(ctrl)
	logger := common.Logger("test")

	store := New(primary, secondary, metadata, TablePartitioner, logger, 10, 5)
	primary.EXPECT().Close()
	secondary.EXPECT().Close()
	metadata.EXPECT().Close()
	defer store.Close()

	metadata.EXPECT().Get("partition1", migrationStatusTable, gomock.Any()).SetArg(2, PartitionMetadata{
		ID:     "partition1",
		Store:  "partition1",
		Status: Migrated,
	}).Return(nil)

	secondary.EXPECT().AllWithinRange(nil, 10, 0, "partition1", nil).Return(nil, nil)

	_, err := store.AllWithinRange(nil, 10, 0, "partition1", nil)
	assert.NoError(t, err)
}

func TestSince_Migrated(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	primary := mocks.NewMockObjectStore(ctrl)
	secondary := mocks.NewMockObjectStore(ctrl)
	metadata := mocks.NewMockObjectStore(ctrl)
	logger := common.Logger("test")

	store := New(primary, secondary, metadata, TablePartitioner, logger, 10, 5)
	primary.EXPECT().Close()
	secondary.EXPECT().Close()
	metadata.EXPECT().Close()
	defer store.Close()

	metadata.EXPECT().Get("partition1", migrationStatusTable, gomock.Any()).SetArg(2, PartitionMetadata{
		ID:     "partition1",
		Store:  "partition1",
		Status: Migrated,
	}).Return(nil)

	secondary.EXPECT().Since("some_id", 10, 0, "partition1").Return(nil, nil)

	_, err := store.Since("some_id", 10, 0, "partition1")
	assert.NoError(t, err)
}

func TestBatchInsert_DuringMigration_Integration(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	primary := mocks.NewMockObjectStore(ctrl)
	secondary := mocks.NewMockObjectStore(ctrl)
	metadata := memory.NewMemoryStore()
	logger := common.Logger("test")

	store := New(primary, secondary, metadata, TablePartitioner, logger, 1, 1)
	defer store.Close()

	partitionID := "p1"
	migratedData1 := map[string]interface{}{"id": "m_key1", "data": "migrated 1"}
	migratedData2 := map[string]interface{}{"id": "m_key2", "data": "migrated 2"}
	batchDoc := map[string]interface{}{"id": "b_key1", "data": "batch inserted"}
	batchData := []any{batchDoc}

	primary.EXPECT().Close()
	secondary.EXPECT().Close()

	// Dual-write from concurrent BatchInsert
	primary.EXPECT().BatchInsert(batchData, partitionID, nil).Return([]string{"b_key1"}, nil)
	secondary.EXPECT().BatchInsert(batchData, partitionID, nil).Return([]string{"b_key1"}, nil)

	// Migration cursor
	rows := mocks.NewMockObjectRows(ctrl)
	primary.EXPECT().AllCursor(partitionID).Return(rows, nil)
	gomock.InOrder(
		rows.EXPECT().Next(gomock.Any()).SetArg(0, migratedData1).Return(true, nil),
		rows.EXPECT().Next(gomock.Any()).SetArg(0, migratedData2).Return(true, nil),
		rows.EXPECT().Next(gomock.Any()).Return(false, nil),
	)
	rows.EXPECT().Close()

	secondary.EXPECT().BatchInsert([]any{migratedData1}, partitionID, nil).Return([]string{"m_key1"}, nil)
	secondary.EXPECT().BatchInsert([]any{migratedData2}, partitionID, nil).Return([]string{"m_key2"}, nil)

	// Concurrent write b_key1 is drained authoritatively from primary to secondary.
	primary.EXPECT().Get("b_key1", partitionID, gomock.Any()).DoAndReturn(func(_, _ string, dst interface{}) error {
		reflect.ValueOf(dst).Elem().Set(reflect.ValueOf(batchDoc))
		return nil
	})
	secondary.EXPECT().Save("b_key1", partitionID, batchDoc).Return("b_key1", nil)

	// Pre-cutover validation
	primary.EXPECT().FilterCount(map[string]interface{}{}, partitionID, nil).Return(int64(3), nil)
	secondary.EXPECT().FilterCount(map[string]interface{}{}, partitionID, nil).Return(int64(3), nil)

	migrationStarted := make(chan struct{})
	resumeMigration := make(chan struct{})
	migrationDone := make(chan bool, 1)

	_, err := metadata.Save(partitionID, migrationStatusTable, &PartitionMetadata{
		ID:     partitionID,
		Store:  partitionID,
		Status: NotMigrated,
	})
	require.NoError(t, err)

	store.workerPool.Enqueue(&migrationJob{
		store:            store,
		partitionID:      partitionID,
		tableName:        partitionID,
		done:             migrationDone,
		migrationStarted: migrationStarted,
		resumeMigration:  resumeMigration,
	})

	<-migrationStarted

	_, err = store.BatchInsert(batchData, partitionID, nil)
	require.NoError(t, err)

	close(resumeMigration)
	waitDone(t, migrationDone)

	var meta PartitionMetadata
	err = metadata.Get(partitionID, migrationStatusTable, &meta)
	require.NoError(t, err)
	assert.Equal(t, Migrated, meta.Status)
}

func TestPartitionConsistency_GetAndAll(t *testing.T) {
	primary := newOrderedMemoryStore()
	secondary := newOrderedMemoryStore()
	metadata := memory.NewMemoryStore()

	_, err := primary.Save("u1", "users", map[string]interface{}{"id": "u1", "name": "alice"})
	require.NoError(t, err)
	_, err = primary.Save("o1", "orders", map[string]interface{}{"id": "o1", "total": 42})
	require.NoError(t, err)

	store := New(primary, secondary, metadata, TablePartitioner, common.Logger("test"), 2, 2)
	defer store.Close()

	done := make(chan bool, 1)
	store.migrationJobHook = func(job *migrationJob) {
		assert.Equal(t, "users", job.partitionID)
		assert.Equal(t, "users", job.tableName)
		job.done = done
	}

	var user map[string]interface{}
	require.NoError(t, store.Get("u1", "users", &user))
	assert.Equal(t, "alice", user["name"])

	waitDone(t, done)

	// users is now Migrated in secondary
	var meta PartitionMetadata
	require.NoError(t, metadata.Get("users", migrationStatusTable, &meta))
	assert.Equal(t, Migrated, meta.Status)

	// orders must still be NotMigrated and readable from primary (not empty secondary).
	store.migrationJobHook = nil
	err = metadata.Get("orders", migrationStatusTable, &meta)
	assert.ErrorIs(t, err, common.ErrNotFound)

	var order map[string]interface{}
	require.NoError(t, store.Get("o1", "orders", &order))
	assert.EqualValues(t, 42, order["total"])
}

func TestResumeMigration_MultiBatch(t *testing.T) {
	primary := newOrderedMemoryStore()
	secondary := newOrderedMemoryStore()
	metadata := memory.NewMemoryStore()

	// Seed 7 records (k1..k7) into primary, and only k1..k2 into secondary.
	for i := 1; i <= 7; i++ {
		id := "k" + string(rune('0'+i))
		doc := map[string]interface{}{"id": id, "v": i}
		_, err := primary.Save(id, "items", doc)
		require.NoError(t, err)
		if i <= 2 {
			_, err = secondary.Save(id, "items", doc)
			require.NoError(t, err)
		}
	}

	// Simulate failed migration stopped after k2.
	_, err := metadata.Save("items", migrationStatusTable, &PartitionMetadata{
		ID:              "items",
		Store:           "items",
		Status:          MigrationFailed,
		LastMigratedKey: "k2",
		UpdatedAt:       time.Now().UTC().Add(-time.Minute),
		LastError:       "simulated interruption",
		Attempts:        1,
	})
	require.NoError(t, err)

	store := New(primary, secondary, metadata, TablePartitioner, common.Logger("test"), 2, 2)
	store.SetRetryCooldown(0)
	defer store.Close()

	done := make(chan bool, 1)
	store.migrationJobHook = func(job *migrationJob) {
		job.done = done
	}

	// Trigger resume via read.
	var dst map[string]interface{}
	require.NoError(t, store.Get("k1", "items", &dst))
	waitDone(t, done)

	var meta PartitionMetadata
	require.NoError(t, metadata.Get("items", migrationStatusTable, &meta))
	assert.Equal(t, Migrated, meta.Status)
	assert.Equal(t, 2, meta.Attempts)

	// Verify all 7 records exist in secondary.
	count, err := secondary.FilterCount(map[string]interface{}{}, "items", nil)
	require.NoError(t, err)
	assert.Equal(t, int64(7), count)
	for i := 1; i <= 7; i++ {
		id := "k" + string(rune('0'+i))
		var got map[string]interface{}
		require.NoError(t, secondary.Get(id, "items", &got), "missing %s in secondary", id)
		assert.EqualValues(t, i, got["v"])
	}
}

func TestFailureAndStaleLeaseRecovery(t *testing.T) {
	t.Run("failure persists MigrationFailed and retries after cooldown", func(t *testing.T) {
		primary := newOrderedMemoryStore()
		secondary := newOrderedMemoryStore()
		metadata := memory.NewMemoryStore()

		for i := 1; i <= 4; i++ {
			id := "r" + string(rune('0'+i))
			_, err := primary.Save(id, "docs", map[string]interface{}{"id": id, "n": i})
			require.NoError(t, err)
		}
		secondary.failNextBat = errors.New("disk full")

		store := New(primary, secondary, metadata, TablePartitioner, common.Logger("test"), 2, 1)
		store.SetRetryCooldown(time.Hour)
		defer store.Close()

		done1 := make(chan bool, 1)
		store.migrationJobHook = func(job *migrationJob) { job.done = done1 }

		var dst map[string]interface{}
		require.NoError(t, store.Get("r1", "docs", &dst))
		waitDone(t, done1)

		var meta PartitionMetadata
		require.NoError(t, metadata.Get("docs", migrationStatusTable, &meta))
		assert.Equal(t, MigrationFailed, meta.Status)
		assert.Contains(t, meta.LastError, "disk full")

		// Inside cooldown, read should NOT re-trigger.
		triggered := false
		store.migrationJobHook = func(job *migrationJob) { triggered = true }
		require.NoError(t, store.Get("r1", "docs", &dst))
		assert.False(t, triggered)

		// After cooldown expires, retry succeeds.
		store.SetRetryCooldown(0)
		done2 := make(chan bool, 1)
		store.migrationJobHook = func(job *migrationJob) { job.done = done2 }
		require.NoError(t, store.Get("r1", "docs", &dst))
		waitDone(t, done2)

		require.NoError(t, metadata.Get("docs", migrationStatusTable, &meta))
		assert.Equal(t, Migrated, meta.Status)
		count, err := secondary.FilterCount(map[string]interface{}{}, "docs", nil)
		require.NoError(t, err)
		assert.Equal(t, int64(4), count)
	})

	t.Run("stale MigrationInProgress is recovered; fresh lease is skipped", func(t *testing.T) {
		primary := newOrderedMemoryStore()
		secondary := newOrderedMemoryStore()
		metadata := memory.NewMemoryStore()

		_, err := primary.Save("x1", "tbl", map[string]interface{}{"id": "x1"})
		require.NoError(t, err)

		// Fresh InProgress -> should NOT trigger.
		_, err = metadata.Save("tbl", migrationStatusTable, &PartitionMetadata{
			ID:        "tbl",
			Store:     "tbl",
			Status:    MigrationInProgress,
			UpdatedAt: time.Now().UTC(),
		})
		require.NoError(t, err)

		store := New(primary, secondary, metadata, TablePartitioner, common.Logger("test"), 2, 1)
		store.SetLeaseTimeout(50 * time.Millisecond)
		defer store.Close()

		triggered := false
		store.migrationJobHook = func(job *migrationJob) { triggered = true }
		var dst map[string]interface{}
		require.NoError(t, store.Get("x1", "tbl", &dst))
		assert.False(t, triggered)

		// Wait past lease timeout -> should recover and migrate.
		time.Sleep(80 * time.Millisecond)
		done := make(chan bool, 1)
		store.migrationJobHook = func(job *migrationJob) { job.done = done }
		require.NoError(t, store.Get("x1", "tbl", &dst))
		waitDone(t, done)

		var meta PartitionMetadata
		require.NoError(t, metadata.Get("tbl", migrationStatusTable, &meta))
		assert.Equal(t, Migrated, meta.Status)
	})
}

func TestConcurrentUpdateAndDeleteDuringMigration(t *testing.T) {
	primary := newOrderedMemoryStore()
	secondary := newOrderedMemoryStore()
	metadata := memory.NewMemoryStore()

	_, err := primary.Save("k1", "users", map[string]interface{}{"id": "k1", "name": "old"})
	require.NoError(t, err)
	_, err = primary.Save("k2", "users", map[string]interface{}{"id": "k2", "name": "to-delete"})
	require.NoError(t, err)
	_, err = primary.Save("k3", "users", map[string]interface{}{"id": "k3", "name": "keep"})
	require.NoError(t, err)

	store := New(primary, secondary, metadata, TablePartitioner, common.Logger("test"), 10, 1)
	defer store.Close()

	migrationStarted := make(chan struct{})
	resumeMigration := make(chan struct{})
	done := make(chan bool, 1)

	store.workerPool.Enqueue(&migrationJob{
		store:            store,
		partitionID:      "users",
		tableName:        "users",
		done:             done,
		migrationStarted: migrationStarted,
		resumeMigration:  resumeMigration,
	})

	// Wait until AllCursor has already snapshotted the OLD state.
	<-migrationStarted

	// Perform concurrent Update on k1 and Delete on k2.
	require.NoError(t, store.Update("k1", "users", map[string]interface{}{"id": "k1", "name": "new"}))
	require.NoError(t, store.Delete("k2", "users"))

	close(resumeMigration)
	waitDone(t, done)

	var meta PartitionMetadata
	require.NoError(t, metadata.Get("users", migrationStatusTable, &meta))
	assert.Equal(t, Migrated, meta.Status)

	// k1 must have "new" (not overwritten by stale "old" snapshot).
	var k1 map[string]interface{}
	require.NoError(t, secondary.Get("k1", "users", &k1))
	assert.Equal(t, "new", k1["name"])

	// k2 must NOT be resurrected in secondary.
	var k2 map[string]interface{}
	err = secondary.Get("k2", "users", &k2)
	assert.ErrorIs(t, err, common.ErrNotFound)

	// k3 must be migrated intact.
	var k3 map[string]interface{}
	require.NoError(t, secondary.Get("k3", "users", &k3))
	assert.Equal(t, "keep", k3["name"])
}

func TestReconciliationQueue_ReplaysFailedSecondaryWrite(t *testing.T) {
	primary := newOrderedMemoryStore()
	secondary := newOrderedMemoryStore()
	metadata := memory.NewMemoryStore()

	store := New(primary, secondary, metadata, TablePartitioner, common.Logger("test"), 10, 1)
	defer store.Close()

	// Fail secondary Save for k1.
	secondary.mu.Lock()
	secondary.failSaveKey["k1"] = errors.New("temporary outage")
	secondary.mu.Unlock()

	_, err := store.Save("k1", "notes", map[string]interface{}{"id": "k1", "body": "hello"})
	require.NoError(t, err)

	// Confirm reconciliation entry exists and blocks cutover validation.
	pending, err := store.hasPendingReconciliation("notes")
	require.NoError(t, err)
	assert.True(t, pending)
	err = store.validatePartition("notes", "notes")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "pending reconciliation")

	// Clear injected error and reconcile.
	secondary.mu.Lock()
	delete(secondary.failSaveKey, "k1")
	secondary.mu.Unlock()

	require.NoError(t, store.ReconcileOnce())

	var got map[string]interface{}
	require.NoError(t, secondary.Get("k1", "notes", &got))
	assert.Equal(t, "hello", got["body"])

	pending, err = store.hasPendingReconciliation("notes")
	require.NoError(t, err)
	assert.False(t, pending)
}

func TestValidationBlocksIncompleteCutover(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	primary := mocks.NewMockObjectStore(ctrl)
	secondary := mocks.NewMockObjectStore(ctrl)
	metadata := memory.NewMemoryStore()

	store := New(primary, secondary, metadata, TablePartitioner, common.Logger("test"), 10, 1)
	defer store.Close()

	primary.EXPECT().Close()
	secondary.EXPECT().Close()

	rows := mocks.NewMockObjectRows(ctrl)
	primary.EXPECT().AllCursor("orders").Return(rows, nil)
	gomock.InOrder(
		rows.EXPECT().Next(gomock.Any()).SetArg(0, map[string]interface{}{"id": "o1"}).Return(true, nil),
		rows.EXPECT().Next(gomock.Any()).Return(false, nil),
	)
	rows.EXPECT().Close()
	secondary.EXPECT().BatchInsert(gomock.Any(), "orders", nil).Return([]string{"o1"}, nil)

	// Primary reports 5 docs, secondary reports 3 -> must NOT flip to Migrated.
	primary.EXPECT().FilterCount(map[string]interface{}{}, "orders", nil).Return(int64(5), nil)
	secondary.EXPECT().FilterCount(map[string]interface{}{}, "orders", nil).Return(int64(3), nil)

	done := make(chan bool, 1)
	store.migrationJobHook = func(job *migrationJob) { job.done = done }
	store.triggerMigration("orders", "orders")
	waitDone(t, done)

	var meta PartitionMetadata
	require.NoError(t, metadata.Get("orders", migrationStatusTable, &meta))
	assert.Equal(t, MigrationFailed, meta.Status)
	assert.Contains(t, meta.LastError, "count mismatch")
}

func TestClose_StopsWorkersBeforeClosingStores(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	primary := mocks.NewMockObjectStore(ctrl)
	secondary := mocks.NewMockObjectStore(ctrl)
	metadata := memory.NewMemoryStore()

	store := New(primary, secondary, metadata, TablePartitioner, common.Logger("test"), 10, 1)

	var jobFinished atomic.Bool
	var closedWhileRunning atomic.Bool

	primary.EXPECT().Close().Do(func() {
		if !jobFinished.Load() {
			closedWhileRunning.Store(true)
		}
	})
	secondary.EXPECT().Close().Do(func() {
		if !jobFinished.Load() {
			closedWhileRunning.Store(true)
		}
	})

	rows := mocks.NewMockObjectRows(ctrl)
	primary.EXPECT().AllCursor("slow").Return(rows, nil)
	rows.EXPECT().Next(gomock.Any()).Return(false, common.ErrEOF)
	rows.EXPECT().Close()
	primary.EXPECT().FilterCount(map[string]interface{}{}, "slow", nil).Return(int64(0), nil)
	secondary.EXPECT().FilterCount(map[string]interface{}{}, "slow", nil).Return(int64(0), nil)

	started := make(chan struct{})
	resume := make(chan struct{})
	done := make(chan bool, 1)
	go func() {
		<-done
		jobFinished.Store(true)
	}()

	store.workerPool.Enqueue(&migrationJob{
		store:            store,
		partitionID:      "slow",
		tableName:        "slow",
		done:             done,
		migrationStarted: started,
		resumeMigration:  resume,
	})

	<-started

	closeDone := make(chan struct{})
	go func() {
		store.Close()
		close(closeDone)
	}()

	// Give Close a moment to prove it waits for the active worker.
	time.Sleep(50 * time.Millisecond)
	assert.False(t, closedWhileRunning.Load(), "stores must not close while worker is active")

	close(resume)
	select {
	case <-closeDone:
	case <-time.After(3 * time.Second):
		t.Fatal("Close() did not complete after worker resumed")
	}
	assert.True(t, jobFinished.Load())
	assert.False(t, closedWhileRunning.Load())
}

func TestSingleDBFailure_PrimaryWriteFails(t *testing.T) {
	primaryErr := errors.New("primary unavailable")
	filter := map[string]interface{}{"status": "active"}

	cases := []struct {
		name string
		run  func(s *ProgressiveMigrationStore, p *mocks.MockObjectStore) error
	}{
		{
			name: "Save",
			run: func(s *ProgressiveMigrationStore, p *mocks.MockObjectStore) error {
				p.EXPECT().Save("k1", "users", "doc").Return("", primaryErr)
				_, err := s.Save("k1", "users", "doc")
				return err
			},
		},
		{
			name: "SaveAll",
			run: func(s *ProgressiveMigrationStore, p *mocks.MockObjectStore) error {
				p.EXPECT().SaveAll("users", "doc1").Return(nil, primaryErr)
				_, err := s.SaveAll("users", "doc1")
				return err
			},
		},
		{
			name: "Update",
			run: func(s *ProgressiveMigrationStore, p *mocks.MockObjectStore) error {
				p.EXPECT().Update("k1", "users", "doc").Return(primaryErr)
				return s.Update("k1", "users", "doc")
			},
		},
		{
			name: "Replace",
			run: func(s *ProgressiveMigrationStore, p *mocks.MockObjectStore) error {
				p.EXPECT().Replace("k1", "users", "doc").Return(primaryErr)
				return s.Replace("k1", "users", "doc")
			},
		},
		{
			name: "Delete",
			run: func(s *ProgressiveMigrationStore, p *mocks.MockObjectStore) error {
				p.EXPECT().Delete("k1", "users").Return(primaryErr)
				return s.Delete("k1", "users")
			},
		},
		{
			name: "BatchInsert",
			run: func(s *ProgressiveMigrationStore, p *mocks.MockObjectStore) error {
				data := []any{map[string]interface{}{"id": "k1"}}
				p.EXPECT().BatchInsert(data, "users", nil).Return(nil, primaryErr)
				_, err := s.BatchInsert(data, "users", nil)
				return err
			},
		},
		{
			name: "BatchUpdate",
			run: func(s *ProgressiveMigrationStore, p *mocks.MockObjectStore) error {
				ids := []any{"k1"}
				data := []any{map[string]interface{}{"id": "k1"}}
				p.EXPECT().BatchUpdate(ids, data, "users", nil).Return(primaryErr)
				return s.BatchUpdate(ids, data, "users", nil)
			},
		},
		{
			name: "BatchDelete",
			run: func(s *ProgressiveMigrationStore, p *mocks.MockObjectStore) error {
				ids := []any{"k1"}
				p.EXPECT().BatchDelete(ids, "users", nil).Return(primaryErr)
				return s.BatchDelete(ids, "users", nil)
			},
		},
		{
			name: "FilterUpdate",
			run: func(s *ProgressiveMigrationStore, p *mocks.MockObjectStore) error {
				p.EXPECT().FilterUpdate(filter, "doc", "users", nil).Return(primaryErr)
				return s.FilterUpdate(filter, "doc", "users", nil)
			},
		},
		{
			name: "FilterReplace",
			run: func(s *ProgressiveMigrationStore, p *mocks.MockObjectStore) error {
				p.EXPECT().FilterReplace(filter, "doc", "users", nil).Return(primaryErr)
				return s.FilterReplace(filter, "doc", "users", nil)
			},
		},
		{
			name: "FilterDelete",
			run: func(s *ProgressiveMigrationStore, p *mocks.MockObjectStore) error {
				p.EXPECT().FilterDelete(filter, "users", nil).Return(primaryErr)
				return s.FilterDelete(filter, "users", nil)
			},
		},
		{
			name: "BatchFilterDelete",
			run: func(s *ProgressiveMigrationStore, p *mocks.MockObjectStore) error {
				filters := []map[string]any{filter}
				p.EXPECT().BatchFilterDelete(filters, "users", nil).Return(primaryErr)
				return s.BatchFilterDelete(filters, "users", nil)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			primary := mocks.NewMockObjectStore(ctrl)
			secondary := mocks.NewMockObjectStore(ctrl)
			metadata := memory.NewMemoryStore()

			primary.EXPECT().Close()
			secondary.EXPECT().Close()

			store := New(primary, secondary, metadata, TablePartitioner, common.Logger("test"), 10, 1)
			defer store.Close()

			// secondary has zero write expectations — gomock verifies it is never called.
			err := tc.run(store, primary)
			assert.ErrorIs(t, err, primaryErr)

			pending, pendErr := store.hasPendingReconciliation("users")
			require.NoError(t, pendErr)
			assert.False(t, pending, "no reconciliation entry should be queued when primary fails")
		})
	}
}

func TestSingleDBFailure_SecondaryWriteAndReconcile(t *testing.T) {
	t.Run("Delete failure on secondary replays deletion from primary", func(t *testing.T) {
		primary := newOrderedMemoryStore()
		secondary := newOrderedMemoryStore()
		metadata := memory.NewMemoryStore()

		doc := map[string]interface{}{"id": "d1", "v": "exists"}
		_, err := primary.Save("d1", "notes", doc)
		require.NoError(t, err)
		_, err = secondary.Save("d1", "notes", doc)
		require.NoError(t, err)

		secondary.mu.Lock()
		secondary.failDelKey["d1"] = errors.New("secondary delete timeout")
		secondary.mu.Unlock()

		store := New(primary, secondary, metadata, TablePartitioner, common.Logger("test"), 10, 1)
		defer store.Close()

		require.NoError(t, store.Delete("d1", "notes"))

		// Primary deleted, secondary still has stale record, reconciliation entry queued.
		var got map[string]interface{}
		assert.ErrorIs(t, primary.Get("d1", "notes", &got), common.ErrNotFound)
		require.NoError(t, secondary.Get("d1", "notes", &got))
		pending, err := store.hasPendingReconciliation("notes")
		require.NoError(t, err)
		assert.True(t, pending)

		// Secondary recovers -> ReconcileOnce replays the deletion.
		secondary.mu.Lock()
		delete(secondary.failDelKey, "d1")
		secondary.mu.Unlock()

		require.NoError(t, store.ReconcileOnce())
		assert.ErrorIs(t, secondary.Get("d1", "notes", &got), common.ErrNotFound)
		pending, err = store.hasPendingReconciliation("notes")
		require.NoError(t, err)
		assert.False(t, pending)
	})

	t.Run("FilterReplace failure on Migrated partition resets and re-triggers migration", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		primary := mocks.NewMockObjectStore(ctrl)
		secondary := mocks.NewMockObjectStore(ctrl)
		metadata := memory.NewMemoryStore()

		primary.EXPECT().Close()
		secondary.EXPECT().Close()

		_, err := metadata.Save("orders", migrationStatusTable, &PartitionMetadata{
			ID:     "orders",
			Store:  "orders",
			Status: Migrated,
		})
		require.NoError(t, err)

		store := New(primary, secondary, metadata, TablePartitioner, common.Logger("test"), 10, 1)
		defer store.Close()

		filter := map[string]interface{}{"status": "pending"}
		primary.EXPECT().FilterReplace(filter, "new", "orders", nil).Return(nil)
		secondary.EXPECT().FilterReplace(filter, "new", "orders", nil).Return(errors.New("secondary down"))

		require.NoError(t, store.FilterReplace(filter, "new", "orders", nil))

		pending, err := store.hasPendingReconciliation("orders")
		require.NoError(t, err)
		assert.True(t, pending)

		// Re-migration triggered by ReconcileOnce.
		rows := mocks.NewMockObjectRows(ctrl)
		primary.EXPECT().AllCursor("orders").Return(rows, nil)
		rows.EXPECT().Next(gomock.Any()).Return(false, common.ErrEOF)
		rows.EXPECT().Close()
		primary.EXPECT().FilterCount(map[string]interface{}{}, "orders", nil).Return(int64(0), nil)
		secondary.EXPECT().FilterCount(map[string]interface{}{}, "orders", nil).Return(int64(0), nil)

		done := make(chan bool, 1)
		var sawResetStatus bool
		store.migrationJobHook = func(job *migrationJob) {
			var meta PartitionMetadata
			if err := metadata.Get("orders", migrationStatusTable, &meta); err == nil && meta.Status == NotMigrated {
				sawResetStatus = true
			}
			job.done = done
		}

		require.NoError(t, store.ReconcileOnce())
		waitDone(t, done)

		assert.True(t, sawResetStatus, "partition should be reset to NotMigrated before re-migration")
		pending, err = store.hasPendingReconciliation("orders")
		require.NoError(t, err)
		assert.False(t, pending)
	})

	t.Run("secondary stays down during ReconcileOnce retains entry and increments attempts", func(t *testing.T) {
		primary := newOrderedMemoryStore()
		secondary := newOrderedMemoryStore()
		metadata := memory.NewMemoryStore()

		secondary.mu.Lock()
		secondary.failSaveKey["k1"] = errors.New("still down")
		secondary.mu.Unlock()

		store := New(primary, secondary, metadata, TablePartitioner, common.Logger("test"), 10, 1)
		defer store.Close()

		_, err := store.Save("k1", "notes", map[string]interface{}{"id": "k1", "body": "v1"})
		require.NoError(t, err)

		require.NoError(t, store.ReconcileOnce())

		var entry ReconciliationEntry
		require.NoError(t, metadata.Get("notes:k1", reconciliationQueueTable, &entry))
		assert.Equal(t, 1, entry.Attempts)
		assert.Contains(t, entry.LastError, "still down")
	})
}

func TestSingleDBFailure_PrimaryReadMigrationAndReconcile(t *testing.T) {
	t.Run("primary read error or ErrNotFound does not trigger migration", func(t *testing.T) {
		for _, pErr := range []error{common.ErrNotFound, errors.New("primary IO error")} {
			ctrl := gomock.NewController(t)
			primary := mocks.NewMockObjectStore(ctrl)
			secondary := mocks.NewMockObjectStore(ctrl)
			metadata := memory.NewMemoryStore()

			primary.EXPECT().Close()
			secondary.EXPECT().Close()

			store := New(primary, secondary, metadata, TablePartitioner, common.Logger("test"), 10, 1)
			triggered := false
			store.migrationJobHook = func(job *migrationJob) { triggered = true }

			primary.EXPECT().Get("k1", "users", gomock.Any()).Return(pErr)

			var dst interface{}
			err := store.Get("k1", "users", &dst)
			assert.ErrorIs(t, err, pErr)
			assert.False(t, triggered)

			store.Close()
			ctrl.Finish()
		}
	})

	t.Run("primary cursor error mid-migration preserves LastMigratedKey", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		primary := mocks.NewMockObjectStore(ctrl)
		secondary := mocks.NewMockObjectStore(ctrl)
		metadata := memory.NewMemoryStore()

		primary.EXPECT().Close()
		secondary.EXPECT().Close()

		store := New(primary, secondary, metadata, TablePartitioner, common.Logger("test"), 2, 1)
		defer store.Close()

		doc1 := map[string]interface{}{"id": "k1", "v": 1}
		doc2 := map[string]interface{}{"id": "k2", "v": 2}
		rows := mocks.NewMockObjectRows(ctrl)
		primary.EXPECT().AllCursor("items").Return(rows, nil)
		gomock.InOrder(
			rows.EXPECT().Next(gomock.Any()).SetArg(0, doc1).Return(true, nil),
			rows.EXPECT().Next(gomock.Any()).SetArg(0, doc2).Return(true, nil),
			rows.EXPECT().Next(gomock.Any()).Return(false, errors.New("cursor broken")),
		)
		rows.EXPECT().Close()
		secondary.EXPECT().BatchInsert([]interface{}{doc1, doc2}, "items", nil).Return([]string{"k1", "k2"}, nil)

		done := make(chan bool, 1)
		store.migrationJobHook = func(job *migrationJob) { job.done = done }
		store.triggerMigration("items", "items")
		waitDone(t, done)

		var meta PartitionMetadata
		require.NoError(t, metadata.Get("items", migrationStatusTable, &meta))
		assert.Equal(t, MigrationFailed, meta.Status)
		assert.Equal(t, "k2", meta.LastMigratedKey)
		assert.Contains(t, meta.LastError, "cursor broken")
	})

	t.Run("primary read error during ReconcileOnce keeps queue entry and skips secondary", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		primary := mocks.NewMockObjectStore(ctrl)
		secondary := mocks.NewMockObjectStore(ctrl)
		metadata := memory.NewMemoryStore()

		primary.EXPECT().Close()
		secondary.EXPECT().Close()

		_, err := metadata.Save("notes:k1", reconciliationQueueTable, &ReconciliationEntry{
			ID:        "notes:k1",
			Store:     "notes",
			Key:       "k1",
			Op:        "save",
			Attempts:  0,
			LastError: "initial failure",
			CreatedAt: time.Now().UTC(),
		})
		require.NoError(t, err)

		store := New(primary, secondary, metadata, TablePartitioner, common.Logger("test"), 10, 1)
		defer store.Close()

		primary.EXPECT().Get("k1", "notes", gomock.Any()).Return(errors.New("primary unavailable"))
		// Strict mock: secondary must NOT be written or deleted.

		require.NoError(t, store.ReconcileOnce())

		var entry ReconciliationEntry
		require.NoError(t, metadata.Get("notes:k1", reconciliationQueueTable, &entry))
		assert.Equal(t, 1, entry.Attempts)
		assert.Contains(t, entry.LastError, "primary unavailable")
	})

	t.Run("primary down after partition Migrated still serves reads from secondary and fails writes", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		primary := mocks.NewMockObjectStore(ctrl)
		secondary := mocks.NewMockObjectStore(ctrl)
		metadata := memory.NewMemoryStore()

		primary.EXPECT().Close()
		secondary.EXPECT().Close()

		_, err := metadata.Save("users", migrationStatusTable, &PartitionMetadata{
			ID:     "users",
			Store:  "users",
			Status: Migrated,
		})
		require.NoError(t, err)

		store := New(primary, secondary, metadata, TablePartitioner, common.Logger("test"), 10, 1)
		defer store.Close()

		secondary.EXPECT().Get("u1", "users", gomock.Any()).DoAndReturn(func(_, _ string, dst interface{}) error {
			reflect.ValueOf(dst).Elem().Set(reflect.ValueOf(map[string]interface{}{"id": "u1", "name": "alice"}))
			return nil
		})
		secondary.EXPECT().All(10, 0, "users").Return(nil, nil)

		var dst map[string]interface{}
		require.NoError(t, store.Get("u1", "users", &dst))
		assert.Equal(t, "alice", dst["name"])
		_, err = store.All(10, 0, "users")
		require.NoError(t, err)

		primaryErr := errors.New("primary down")
		primary.EXPECT().Save("u2", "users", "doc").Return("", primaryErr)
		_, err = store.Save("u2", "users", "doc")
		assert.ErrorIs(t, err, primaryErr)
	})
}

func TestSingleDBFailure_SecondaryReadAfterCutover(t *testing.T) {
	t.Run("secondary IO error falls back to primary", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		primary := mocks.NewMockObjectStore(ctrl)
		secondary := mocks.NewMockObjectStore(ctrl)
		metadata := memory.NewMemoryStore()

		primary.EXPECT().Close()
		secondary.EXPECT().Close()

		_, err := metadata.Save("users", migrationStatusTable, &PartitionMetadata{
			ID:     "users",
			Store:  "users",
			Status: Migrated,
		})
		require.NoError(t, err)

		store := New(primary, secondary, metadata, TablePartitioner, common.Logger("test"), 10, 1)
		defer store.Close()

		secErr := errors.New("secondary IO error")
		secondary.EXPECT().Get("u1", "users", gomock.Any()).Return(secErr)
		primary.EXPECT().Get("u1", "users", gomock.Any()).DoAndReturn(func(_, _ string, dst interface{}) error {
			reflect.ValueOf(dst).Elem().Set(reflect.ValueOf(map[string]interface{}{"id": "u1", "name": "from-primary"}))
			return nil
		})

		secondary.EXPECT().All(5, 0, "users").Return(nil, secErr)
		primary.EXPECT().All(5, 0, "users").Return(nil, nil)

		secondary.EXPECT().FilterCount(map[string]interface{}{}, "users", nil).Return(int64(0), secErr)
		primary.EXPECT().FilterCount(map[string]interface{}{}, "users", nil).Return(int64(7), nil)

		var dst map[string]interface{}
		require.NoError(t, store.Get("u1", "users", &dst))
		assert.Equal(t, "from-primary", dst["name"])

		_, err = store.All(5, 0, "users")
		require.NoError(t, err)

		cnt, err := store.FilterCount(map[string]interface{}{}, "users", nil)
		require.NoError(t, err)
		assert.Equal(t, int64(7), cnt)
	})

	t.Run("secondary ErrNotFound does NOT fall back to primary", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		primary := mocks.NewMockObjectStore(ctrl)
		secondary := mocks.NewMockObjectStore(ctrl)
		metadata := memory.NewMemoryStore()

		primary.EXPECT().Close()
		secondary.EXPECT().Close()

		_, err := metadata.Save("users", migrationStatusTable, &PartitionMetadata{
			ID:     "users",
			Store:  "users",
			Status: Migrated,
		})
		require.NoError(t, err)

		store := New(primary, secondary, metadata, TablePartitioner, common.Logger("test"), 10, 1)
		defer store.Close()

		secondary.EXPECT().Get("missing", "users", gomock.Any()).Return(common.ErrNotFound)
		// Strict mock: primary.Get must NOT be called.

		var dst interface{}
		assert.ErrorIs(t, store.Get("missing", "users", &dst), common.ErrNotFound)
	})
}

func TestSingleDBFailure_MetadataDBErrors(t *testing.T) {
	t.Run("metadata Get error fails reads instead of assuming NotMigrated", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		primary := mocks.NewMockObjectStore(ctrl)
		secondary := mocks.NewMockObjectStore(ctrl)
		metadata := mocks.NewMockObjectStore(ctrl)

		primary.EXPECT().Close()
		secondary.EXPECT().Close()
		metadata.EXPECT().Close()

		store := New(primary, secondary, metadata, TablePartitioner, common.Logger("test"), 10, 1)
		defer store.Close()

		metaErr := errors.New("metadata corrupted")
		metadata.EXPECT().Get("users", migrationStatusTable, gomock.Any()).Return(metaErr).Times(3)

		var dst interface{}
		assert.ErrorIs(t, store.Get("u1", "users", &dst), metaErr)
		_, err := store.All(10, 0, "users")
		assert.ErrorIs(t, err, metaErr)
		_, err = store.FilterCount(map[string]interface{}{}, "users", nil)
		assert.ErrorIs(t, err, metaErr)
	})

	t.Run("metadata Save error on InProgress aborts migration before touching secondary", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		primary := mocks.NewMockObjectStore(ctrl)
		secondary := mocks.NewMockObjectStore(ctrl)
		metadata := mocks.NewMockObjectStore(ctrl)

		primary.EXPECT().Close()
		secondary.EXPECT().Close()
		metadata.EXPECT().Close()

		store := New(primary, secondary, metadata, TablePartitioner, common.Logger("test"), 10, 1)
		defer store.Close()

		metadata.EXPECT().Get("users", migrationStatusTable, gomock.Any()).Return(common.ErrNotFound)
		metadata.EXPECT().Save("users", migrationStatusTable, gomock.Any()).Return("", errors.New("meta write failed"))

		done := make(chan bool, 1)
		store.migrationJobHook = func(job *migrationJob) { job.done = done }
		store.triggerMigration("users", "users")
		waitDone(t, done)
	})

	t.Run("metadata Save error on checkpoint stops migration without marking Migrated", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		primary := mocks.NewMockObjectStore(ctrl)
		secondary := mocks.NewMockObjectStore(ctrl)
		metadata := mocks.NewMockObjectStore(ctrl)

		primary.EXPECT().Close()
		secondary.EXPECT().Close()
		metadata.EXPECT().Close()

		store := New(primary, secondary, metadata, TablePartitioner, common.Logger("test"), 1, 1)
		defer store.Close()

		doc1 := map[string]interface{}{"id": "k1"}
		rows := mocks.NewMockObjectRows(ctrl)
		metadata.EXPECT().Get("items", migrationStatusTable, gomock.Any()).Return(common.ErrNotFound)
		metadata.EXPECT().Save("items", migrationStatusTable, gomock.Any()).Return("items", nil) // InProgress
		primary.EXPECT().AllCursor("items").Return(rows, nil)
		rows.EXPECT().Next(gomock.Any()).SetArg(0, doc1).Return(true, nil)
		rows.EXPECT().Close()
		secondary.EXPECT().BatchInsert([]interface{}{doc1}, "items", nil).Return([]string{"k1"}, nil)
		metadata.EXPECT().Save("items", migrationStatusTable, gomock.Any()).Return("", errors.New("checkpoint write failed"))
		// fail() also attempts to persist MigrationFailed
		metadata.EXPECT().Save("items", migrationStatusTable, gomock.Any()).Return("", errors.New("checkpoint write failed"))

		done := make(chan bool, 1)
		store.migrationJobHook = func(job *migrationJob) { job.done = done }
		store.triggerMigration("items", "items")
		waitDone(t, done)
	})

	t.Run("metadata Save error during enqueueReconciliation does not fail primary Save", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		primary := mocks.NewMockObjectStore(ctrl)
		secondary := mocks.NewMockObjectStore(ctrl)
		metadata := mocks.NewMockObjectStore(ctrl)

		primary.EXPECT().Close()
		secondary.EXPECT().Close()
		metadata.EXPECT().Close()

		store := New(primary, secondary, metadata, TablePartitioner, common.Logger("test"), 10, 1)
		defer store.Close()

		primary.EXPECT().Save("k1", "users", "doc").Return("k1", nil)
		secondary.EXPECT().Save("k1", "users", "doc").Return("", errors.New("secondary failed"))
		metadata.EXPECT().Save("users:k1", reconciliationQueueTable, gomock.Any()).Return("", errors.New("metadata failed"))

		id, err := store.Save("k1", "users", "doc")
		assert.NoError(t, err)
		assert.Equal(t, "k1", id)
	})
}

func TestSingleDBFailure_ValidationCountErrors(t *testing.T) {
	cases := []struct {
		name       string
		primaryErr error
		secErr     error
		wantSubstr string
	}{
		{
			name:       "primary FilterCount error blocks cutover",
			primaryErr: errors.New("primary count boom"),
			wantSubstr: "primary count",
		},
		{
			name:       "secondary FilterCount error blocks cutover",
			secErr:     errors.New("secondary count boom"),
			wantSubstr: "secondary count",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			primary := mocks.NewMockObjectStore(ctrl)
			secondary := mocks.NewMockObjectStore(ctrl)
			metadata := memory.NewMemoryStore()

			primary.EXPECT().Close()
			secondary.EXPECT().Close()

			store := New(primary, secondary, metadata, TablePartitioner, common.Logger("test"), 10, 1)
			defer store.Close()

			rows := mocks.NewMockObjectRows(ctrl)
			primary.EXPECT().AllCursor("orders").Return(rows, nil)
			rows.EXPECT().Next(gomock.Any()).Return(false, common.ErrEOF)
			rows.EXPECT().Close()

			if tc.primaryErr != nil {
				primary.EXPECT().FilterCount(map[string]interface{}{}, "orders", nil).Return(int64(0), tc.primaryErr)
			} else {
				primary.EXPECT().FilterCount(map[string]interface{}{}, "orders", nil).Return(int64(0), nil)
				secondary.EXPECT().FilterCount(map[string]interface{}{}, "orders", nil).Return(int64(0), tc.secErr)
			}

			done := make(chan bool, 1)
			store.migrationJobHook = func(job *migrationJob) { job.done = done }
			store.triggerMigration("orders", "orders")
			waitDone(t, done)

			var meta PartitionMetadata
			require.NoError(t, metadata.Get("orders", migrationStatusTable, &meta))
			assert.Equal(t, MigrationFailed, meta.Status)
			assert.Contains(t, meta.LastError, tc.wantSubstr)
		})
	}
}
