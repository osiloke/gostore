package progressive

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/osiloke/gostore/common"
	"github.com/osiloke/gostore/worker"
)

const (
	migrationStatusTable     = "migration_status"
	reconciliationQueueTable = "reconciliation_queue"

	defaultLeaseTimeout      = 5 * time.Minute
	defaultRetryCooldown     = 30 * time.Second
	defaultReconcileInterval = 5 * time.Second
	defaultPendingQueueSize  = 1024
)

// MigrationStatus represents the migration state of a partition.
type MigrationStatus int

const (
	// NotMigrated means the partition has not been migrated.
	NotMigrated MigrationStatus = iota
	// MigrationInProgress means the partition is currently being migrated.
	MigrationInProgress
	// Migrated means the partition has been fully migrated and validated.
	Migrated
	// MigrationFailed means the last migration attempt failed and can be retried after cooldown.
	MigrationFailed
)

// PartitionFunc determines the partition ID for a given store (table) and key.
// For table-scoped stores, use TablePartitioner.
type PartitionFunc func(store, key string) string

// TablePartitioner partitions data by table (store) name so point reads and
// table scans always resolve to the same partition ID.
func TablePartitioner(store, _ string) string {
	return store
}

// PartitionMetadata stores the migration status of a partition in the metadata store.
type PartitionMetadata struct {
	ID              string          `json:"id"`
	Store           string          `json:"store,omitempty"`
	Status          MigrationStatus `json:"status"`
	LastMigratedKey string          `json:"lastMigratedKey"`
	UpdatedAt       time.Time       `json:"updatedAt,omitempty"`
	LastError       string          `json:"lastError,omitempty"`
	Attempts        int             `json:"attempts,omitempty"`
}

// ReconciliationEntry represents a failed secondary write queued for replay
// from the authoritative primary store.
type ReconciliationEntry struct {
	ID        string                 `json:"id"`
	Store     string                 `json:"store"`
	Key       string                 `json:"key,omitempty"`
	Op        string                 `json:"op"`
	Filter    map[string]interface{} `json:"filter,omitempty"`
	Attempts  int                    `json:"attempts"`
	LastError string                 `json:"lastError,omitempty"`
	CreatedAt time.Time              `json:"createdAt"`
}

type countableStore interface {
	Count(store string) (int64, error)
}

type partitionMutations struct {
	mu            sync.Mutex
	activeCount   int
	dirtyKeys     map[string]struct{}
	deletedKeys   map[string]struct{}
	filterMutated bool
}

func newPartitionMutations() *partitionMutations {
	return &partitionMutations{
		dirtyKeys:   make(map[string]struct{}),
		deletedKeys: make(map[string]struct{}),
	}
}

func (m *partitionMutations) recordWrite(key string) {
	if key == "" {
		return
	}
	m.mu.Lock()
	delete(m.deletedKeys, key)
	m.dirtyKeys[key] = struct{}{}
	m.mu.Unlock()
}

func (m *partitionMutations) recordDelete(key string) {
	if key == "" {
		return
	}
	m.mu.Lock()
	delete(m.dirtyKeys, key)
	m.deletedKeys[key] = struct{}{}
	m.mu.Unlock()
}

func (m *partitionMutations) recordFilterMutation() {
	m.mu.Lock()
	m.filterMutated = true
	m.mu.Unlock()
}

func (m *partitionMutations) filterBatch(batch []interface{}) []interface{} {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.dirtyKeys) == 0 && len(m.deletedKeys) == 0 {
		return batch
	}
	filtered := make([]interface{}, 0, len(batch))
	for _, item := range batch {
		id := extractID(item)
		if id != "" {
			if _, isDeleted := m.deletedKeys[id]; isDeleted {
				continue
			}
			if _, isDirty := m.dirtyKeys[id]; isDirty {
				continue
			}
		}
		filtered = append(filtered, item)
	}
	return filtered
}

func (m *partitionMutations) drain() (dirty []string, deleted []string, filterMutated bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	filterMutated = m.filterMutated
	if len(m.dirtyKeys) > 0 {
		dirty = make([]string, 0, len(m.dirtyKeys))
		for k := range m.dirtyKeys {
			dirty = append(dirty, k)
		}
		m.dirtyKeys = make(map[string]struct{})
	}
	if len(m.deletedKeys) > 0 {
		deleted = make([]string, 0, len(m.deletedKeys))
		for k := range m.deletedKeys {
			deleted = append(deleted, k)
		}
		m.deletedKeys = make(map[string]struct{})
	}
	m.filterMutated = false
	return dirty, deleted, filterMutated
}

// ProgressiveMigrationStore progressively migrates data from a primary to a
// secondary store while serving live traffic. It implements common.ObjectStore.
type ProgressiveMigrationStore struct {
	primary     common.ObjectStore
	secondary   common.ObjectStore
	metadata    common.ObjectStore
	partitioner PartitionFunc
	logger      *common.ZerologLogger
	batchSize   int
	workerPool  *worker.WorkerPool

	partitionLocks sync.Map // partitionID -> *sync.Mutex
	inFlight       sync.Map // partitionID -> struct{}

	mutationsMu     sync.Mutex
	activeMutations map[string]*partitionMutations // tableName -> *partitionMutations

	pendingJobs  chan *migrationJob
	dispatcherWg sync.WaitGroup
	ctx          context.Context
	cancel       context.CancelFunc
	closeMu      sync.RWMutex
	closed       bool
	closeOnce    sync.Once

	cfgMu             sync.RWMutex
	leaseTimeout      time.Duration
	retryCooldown     time.Duration
	reconcileInterval time.Duration

	migrationJobHook func(*migrationJob) // for testing
}

// New creates a new ProgressiveMigrationStore.
//
// If partitioner is nil, TablePartitioner is used so reads and migrations
// consistently partition by table (store) name.
func New(
	primary, secondary, metadata common.ObjectStore,
	partitioner PartitionFunc,
	logger *common.ZerologLogger,
	batchSize int,
	numWorkers int,
) *ProgressiveMigrationStore {
	if batchSize <= 0 {
		batchSize = 100
	}
	if numWorkers <= 0 {
		numWorkers = 10
	}
	if partitioner == nil {
		partitioner = TablePartitioner
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &ProgressiveMigrationStore{
		primary:           primary,
		secondary:         secondary,
		metadata:          metadata,
		partitioner:       partitioner,
		logger:            logger,
		batchSize:         batchSize,
		workerPool:        worker.NewWorkerPool(numWorkers),
		activeMutations:   make(map[string]*partitionMutations),
		pendingJobs:       make(chan *migrationJob, defaultPendingQueueSize),
		ctx:               ctx,
		cancel:            cancel,
		leaseTimeout:      defaultLeaseTimeout,
		retryCooldown:     defaultRetryCooldown,
		reconcileInterval: defaultReconcileInterval,
	}
	s.dispatcherWg.Add(1)
	go s.dispatchJobs()
	return s
}

// SetLeaseTimeout configures how long a MigrationInProgress entry is considered
// active before it can be recovered as stale.
func (s *ProgressiveMigrationStore) SetLeaseTimeout(d time.Duration) {
	if d <= 0 {
		return
	}
	s.cfgMu.Lock()
	s.leaseTimeout = d
	s.cfgMu.Unlock()
}

// SetRetryCooldown configures how long to wait after MigrationFailed before
// retrying a partition migration.
func (s *ProgressiveMigrationStore) SetRetryCooldown(d time.Duration) {
	if d < 0 {
		return
	}
	s.cfgMu.Lock()
	s.retryCooldown = d
	s.cfgMu.Unlock()
}

// SetReconcileInterval configures the polling interval for StartReconciler.
func (s *ProgressiveMigrationStore) SetReconcileInterval(d time.Duration) {
	if d <= 0 {
		return
	}
	s.cfgMu.Lock()
	s.reconcileInterval = d
	s.cfgMu.Unlock()
}

func (s *ProgressiveMigrationStore) getLeaseTimeout() time.Duration {
	s.cfgMu.RLock()
	d := s.leaseTimeout
	s.cfgMu.RUnlock()
	return d
}

func (s *ProgressiveMigrationStore) getRetryCooldown() time.Duration {
	s.cfgMu.RLock()
	d := s.retryCooldown
	s.cfgMu.RUnlock()
	return d
}

func (s *ProgressiveMigrationStore) getReconcileInterval() time.Duration {
	s.cfgMu.RLock()
	d := s.reconcileInterval
	s.cfgMu.RUnlock()
	return d
}

func (s *ProgressiveMigrationStore) dispatchJobs() {
	defer s.dispatcherWg.Done()
	for job := range s.pendingJobs {
		s.workerPool.Enqueue(job)
	}
}

func (s *ProgressiveMigrationStore) partitionFor(store, key string) string {
	id := s.partitioner(store, key)
	if id == "" {
		return store
	}
	return id
}

func (s *ProgressiveMigrationStore) getPartitionLock(partitionID string) *sync.Mutex {
	mu, _ := s.partitionLocks.LoadOrStore(partitionID, &sync.Mutex{})
	return mu.(*sync.Mutex)
}

func (s *ProgressiveMigrationStore) beginMutationTracking(tableName string) *partitionMutations {
	s.mutationsMu.Lock()
	defer s.mutationsMu.Unlock()
	m, ok := s.activeMutations[tableName]
	if !ok {
		m = newPartitionMutations()
		s.activeMutations[tableName] = m
	}
	m.mu.Lock()
	m.activeCount++
	m.mu.Unlock()
	return m
}

func (s *ProgressiveMigrationStore) endMutationTracking(tableName string) {
	s.mutationsMu.Lock()
	defer s.mutationsMu.Unlock()
	m, ok := s.activeMutations[tableName]
	if !ok {
		return
	}
	m.mu.Lock()
	m.activeCount--
	remaining := m.activeCount
	m.mu.Unlock()
	if remaining <= 0 {
		delete(s.activeMutations, tableName)
	}
}

func (s *ProgressiveMigrationStore) getActiveMutations(tableName string) *partitionMutations {
	s.mutationsMu.Lock()
	m := s.activeMutations[tableName]
	s.mutationsMu.Unlock()
	return m
}

func (s *ProgressiveMigrationStore) recordKeyWrite(store, key string) {
	if key == "" {
		return
	}
	if m := s.getActiveMutations(store); m != nil {
		m.recordWrite(key)
	}
}

func (s *ProgressiveMigrationStore) recordKeyDelete(store, key string) {
	if key == "" {
		return
	}
	if m := s.getActiveMutations(store); m != nil {
		m.recordDelete(key)
	}
}

func (s *ProgressiveMigrationStore) recordFilterMutation(store string) {
	if m := s.getActiveMutations(store); m != nil {
		m.recordFilterMutation()
	}
}

func extractID(src interface{}) string {
	if src == nil {
		return ""
	}
	switch v := src.(type) {
	case map[string]interface{}:
		if id, ok := v["id"].(string); ok {
			return id
		}
	case common.HasID:
		return v.GetId()
	}
	return ""
}

func keyString(raw interface{}) string {
	if raw == nil {
		return ""
	}
	if s, ok := raw.(string); ok {
		return s
	}
	return fmt.Sprintf("%v", raw)
}

// CreateDatabase creates a database in both the primary and secondary stores.
func (s *ProgressiveMigrationStore) CreateDatabase() error {
	if err := s.primary.CreateDatabase(); err != nil {
		return err
	}
	return s.secondary.CreateDatabase()
}

// CreateTable creates a table in both the primary and secondary stores.
func (s *ProgressiveMigrationStore) CreateTable(table string, sample interface{}) error {
	if err := s.primary.CreateTable(table, sample); err != nil {
		return err
	}
	return s.secondary.CreateTable(table, sample)
}

// GetStore returns the primary store.
func (s *ProgressiveMigrationStore) GetStore() interface{} {
	return s.primary.GetStore()
}

// Stats returns statistics from the primary store.
func (s *ProgressiveMigrationStore) Stats(store string) (map[string]interface{}, error) {
	return s.primary.Stats(store)
}

// Save saves an object to the store using dual-write.
func (s *ProgressiveMigrationStore) Save(key, store string, src any) (string, error) {
	if key != "" {
		s.recordKeyWrite(store, key)
	}
	id, err := s.primary.Save(key, store, src)
	if err != nil {
		return "", err
	}
	if id != "" && id != key {
		s.recordKeyWrite(store, id)
	}

	if _, err := s.secondary.Save(key, store, src); err != nil {
		s.logger.Error("failed to write to secondary store during Save", "error", err, "key", key, "store", store)
		reconcileKey := id
		if reconcileKey == "" {
			reconcileKey = key
		}
		s.enqueueReconciliation(store, reconcileKey, "save", nil, err)
	}

	return id, nil
}

// SaveAll saves multiple objects to the store using dual-write.
func (s *ProgressiveMigrationStore) SaveAll(store string, src ...interface{}) (keys []string, err error) {
	for _, item := range src {
		if id := extractID(item); id != "" {
			s.recordKeyWrite(store, id)
		}
	}
	keys, err = s.primary.SaveAll(store, src...)
	if err != nil {
		return nil, err
	}
	for _, k := range keys {
		s.recordKeyWrite(store, k)
	}
	if _, err := s.secondary.SaveAll(store, src...); err != nil {
		s.logger.Error("failed to write to secondary store during SaveAll", "error", err, "store", store)
		if len(keys) > 0 {
			for _, k := range keys {
				s.enqueueReconciliation(store, k, "save", nil, err)
			}
		} else {
			s.enqueueReconciliation(store, "", "save_all", nil, err)
		}
	}
	return keys, nil
}

// Update updates an object in the store using dual-write.
func (s *ProgressiveMigrationStore) Update(key, store string, src any) error {
	s.recordKeyWrite(store, key)
	if err := s.primary.Update(key, store, src); err != nil {
		return err
	}

	if err := s.secondary.Update(key, store, src); err != nil {
		s.logger.Error("failed to write to secondary store during Update", "error", err, "key", key, "store", store)
		s.enqueueReconciliation(store, key, "update", nil, err)
	}

	return nil
}

// Delete deletes an object from the store using dual-write.
func (s *ProgressiveMigrationStore) Delete(key, store string) error {
	s.recordKeyDelete(store, key)
	if err := s.primary.Delete(key, store); err != nil {
		return err
	}

	if err := s.secondary.Delete(key, store); err != nil && !errors.Is(err, common.ErrNotFound) {
		s.logger.Error("failed to write to secondary store during Delete", "error", err, "key", key, "store", store)
		s.enqueueReconciliation(store, key, "delete", nil, err)
	}

	return nil
}

// BatchInsert inserts multiple objects into the store using dual-write.
func (s *ProgressiveMigrationStore) BatchInsert(data []any, store string, opts common.ObjectStoreOptions) ([]string, error) {
	for _, item := range data {
		if id := extractID(item); id != "" {
			s.recordKeyWrite(store, id)
		}
	}
	ids, err := s.primary.BatchInsert(data, store, opts)
	if err != nil {
		return nil, err
	}
	for _, id := range ids {
		s.recordKeyWrite(store, id)
	}

	if _, err := s.secondary.BatchInsert(data, store, opts); err != nil {
		s.logger.Error("failed to write to secondary store during BatchInsert", "error", err, "store", store)
		if len(ids) > 0 {
			for _, id := range ids {
				s.enqueueReconciliation(store, id, "batch_insert", nil, err)
			}
		} else {
			s.enqueueReconciliation(store, "", "batch_insert", nil, err)
		}
	}

	return ids, nil
}

// BatchUpdate updates multiple objects in the store using dual-write.
func (s *ProgressiveMigrationStore) BatchUpdate(id, data []any, store string, opts common.ObjectStoreOptions) error {
	for _, rawID := range id {
		s.recordKeyWrite(store, keyString(rawID))
	}
	if err := s.primary.BatchUpdate(id, data, store, opts); err != nil {
		return err
	}

	if err := s.secondary.BatchUpdate(id, data, store, opts); err != nil {
		s.logger.Error("failed to write to secondary store during BatchUpdate", "error", err, "store", store)
		if len(id) > 0 {
			for _, rawID := range id {
				s.enqueueReconciliation(store, keyString(rawID), "batch_update", nil, err)
			}
		} else {
			s.enqueueReconciliation(store, "", "batch_update", nil, err)
		}
	}

	return nil
}

// BatchDelete deletes multiple objects from the store using dual-write.
func (s *ProgressiveMigrationStore) BatchDelete(ids []any, store string, opts common.ObjectStoreOptions) error {
	for _, rawID := range ids {
		s.recordKeyDelete(store, keyString(rawID))
	}
	if err := s.primary.BatchDelete(ids, store, opts); err != nil {
		return err
	}

	if err := s.secondary.BatchDelete(ids, store, opts); err != nil {
		s.logger.Error("failed to write to secondary store during BatchDelete", "error", err, "store", store)
		if len(ids) > 0 {
			for _, rawID := range ids {
				s.enqueueReconciliation(store, keyString(rawID), "batch_delete", nil, err)
			}
		} else {
			s.enqueueReconciliation(store, "", "batch_delete", nil, err)
		}
	}

	return nil
}

// BatchFilterDelete deletes multiple objects from the store based on filters using dual-write.
func (s *ProgressiveMigrationStore) BatchFilterDelete(filter []map[string]any, store string, opts common.ObjectStoreOptions) error {
	s.recordFilterMutation(store)
	if err := s.primary.BatchFilterDelete(filter, store, opts); err != nil {
		return err
	}

	if err := s.secondary.BatchFilterDelete(filter, store, opts); err != nil {
		s.logger.Error("failed to write to secondary store during BatchFilterDelete", "error", err, "store", store)
		s.enqueueReconciliation(store, "", "batch_filter_delete", nil, err)
	}

	return nil
}

// Replace replaces an existing document with a new one using dual-write.
func (s *ProgressiveMigrationStore) Replace(key string, store string, src interface{}) error {
	s.recordKeyWrite(store, key)
	if err := s.primary.Replace(key, store, src); err != nil {
		return err
	}

	if err := s.secondary.Replace(key, store, src); err != nil {
		s.logger.Error("failed to write to secondary store during Replace", "error", err, "key", key, "store", store)
		s.enqueueReconciliation(store, key, "replace", nil, err)
	}

	return nil
}

// FilterUpdate updates multiple documents matching a filter using dual-write.
func (s *ProgressiveMigrationStore) FilterUpdate(filter map[string]interface{}, src interface{}, store string, opts common.ObjectStoreOptions) error {
	s.recordFilterMutation(store)
	if err := s.primary.FilterUpdate(filter, src, store, opts); err != nil {
		return err
	}

	if err := s.secondary.FilterUpdate(filter, src, store, opts); err != nil {
		s.logger.Error("failed to write to secondary store during FilterUpdate", "error", err, "store", store)
		s.enqueueReconciliation(store, "", "filter_update", filter, err)
	}

	return nil
}

// FilterReplace replaces multiple documents matching a filter using dual-write.
func (s *ProgressiveMigrationStore) FilterReplace(filter map[string]interface{}, src interface{}, store string, opts common.ObjectStoreOptions) error {
	s.recordFilterMutation(store)
	if err := s.primary.FilterReplace(filter, src, store, opts); err != nil {
		return err
	}

	if err := s.secondary.FilterReplace(filter, src, store, opts); err != nil {
		s.logger.Error("failed to write to secondary store during FilterReplace", "error", err, "store", store)
		s.enqueueReconciliation(store, "", "filter_replace", filter, err)
	}

	return nil
}

// FilterDelete removes multiple documents matching a filter using dual-write.
func (s *ProgressiveMigrationStore) FilterDelete(filter map[string]interface{}, store string, opts common.ObjectStoreOptions) error {
	s.recordFilterMutation(store)
	if err := s.primary.FilterDelete(filter, store, opts); err != nil {
		return err
	}

	if err := s.secondary.FilterDelete(filter, store, opts); err != nil {
		s.logger.Error("failed to write to secondary store during FilterDelete", "error", err, "store", store)
		s.enqueueReconciliation(store, "", "filter_delete", filter, err)
	}

	return nil
}

func isSecondaryReadFailure(err error) bool {
	return err != nil && !errors.Is(err, common.ErrNotFound)
}

// FilterCount counts documents matching a filter, routing to secondary once migrated.
func (s *ProgressiveMigrationStore) FilterCount(filter map[string]interface{}, store string, opts common.ObjectStoreOptions) (int64, error) {
	partitionID := s.partitionFor(store, "")
	meta, err := s.getPartitionMetadata(partitionID)
	if err != nil {
		return 0, err
	}
	if meta.Status == Migrated {
		n, secErr := s.secondary.FilterCount(filter, store, opts)
		if isSecondaryReadFailure(secErr) {
			s.logger.Warn("falling back to primary store after secondary read failure", "op", "FilterCount", "store", store, "error", secErr)
			return s.primary.FilterCount(filter, store, opts)
		}
		return n, secErr
	}
	return s.primary.FilterCount(filter, store, opts)
}

// FilterGetAll retrieves multiple documents matching a filter.
func (s *ProgressiveMigrationStore) FilterGetAll(filter map[string]interface{}, count int, skip int, store string, opts common.ObjectStoreOptions) (common.ObjectRows, error) {
	partitionID := s.partitionFor(store, "")
	meta, err := s.getPartitionMetadata(partitionID)
	if err != nil {
		return nil, err
	}

	if meta.Status == Migrated {
		rows, secErr := s.secondary.FilterGetAll(filter, count, skip, store, opts)
		if isSecondaryReadFailure(secErr) {
			s.logger.Warn("falling back to primary store after secondary read failure", "op", "FilterGetAll", "store", store, "error", secErr)
			return s.primary.FilterGetAll(filter, count, skip, store, opts)
		}
		return rows, secErr
	}

	rows, err := s.primary.FilterGetAll(filter, count, skip, store, opts)
	if err != nil {
		return nil, err
	}

	if s.shouldTriggerMigration(meta) {
		s.triggerMigration(partitionID, store)
	}

	return rows, nil
}

// Query retrieves documents matching a filter and calculates aggregations.
func (s *ProgressiveMigrationStore) Query(filter, aggregates map[string]interface{}, count int, skip int, store string, opts common.ObjectStoreOptions) (common.ObjectRows, common.AggregateResult, error) {
	partitionID := s.partitionFor(store, "")
	meta, err := s.getPartitionMetadata(partitionID)
	if err != nil {
		return nil, nil, err
	}

	if meta.Status == Migrated {
		rows, agg, secErr := s.secondary.Query(filter, aggregates, count, skip, store, opts)
		if isSecondaryReadFailure(secErr) {
			s.logger.Warn("falling back to primary store after secondary read failure", "op", "Query", "store", store, "error", secErr)
			return s.primary.Query(filter, aggregates, count, skip, store, opts)
		}
		return rows, agg, secErr
	}

	rows, agg, err := s.primary.Query(filter, aggregates, count, skip, store, opts)
	if err != nil {
		return nil, nil, err
	}

	if s.shouldTriggerMigration(meta) {
		s.triggerMigration(partitionID, store)
	}

	return rows, agg, nil
}

// FilterSince retrieves all documents after a specific ID matching a filter.
func (s *ProgressiveMigrationStore) FilterSince(id string, filter map[string]interface{}, count int, skip int, store string, opts common.ObjectStoreOptions) (common.ObjectRows, error) {
	partitionID := s.partitionFor(store, "")
	meta, err := s.getPartitionMetadata(partitionID)
	if err != nil {
		return nil, err
	}

	if meta.Status == Migrated {
		rows, secErr := s.secondary.FilterSince(id, filter, count, skip, store, opts)
		if isSecondaryReadFailure(secErr) {
			s.logger.Warn("falling back to primary store after secondary read failure", "op", "FilterSince", "store", store, "error", secErr)
			return s.primary.FilterSince(id, filter, count, skip, store, opts)
		}
		return rows, secErr
	}

	rows, err := s.primary.FilterSince(id, filter, count, skip, store, opts)
	if err != nil {
		return nil, err
	}

	if s.shouldTriggerMigration(meta) {
		s.triggerMigration(partitionID, store)
	}

	return rows, nil
}

// FilterBefore retrieves all documents before a specific ID matching a filter.
func (s *ProgressiveMigrationStore) FilterBefore(id string, filter map[string]interface{}, count int, skip int, store string, opts common.ObjectStoreOptions) (common.ObjectRows, error) {
	partitionID := s.partitionFor(store, "")
	meta, err := s.getPartitionMetadata(partitionID)
	if err != nil {
		return nil, err
	}

	if meta.Status == Migrated {
		rows, secErr := s.secondary.FilterBefore(id, filter, count, skip, store, opts)
		if isSecondaryReadFailure(secErr) {
			s.logger.Warn("falling back to primary store after secondary read failure", "op", "FilterBefore", "store", store, "error", secErr)
			return s.primary.FilterBefore(id, filter, count, skip, store, opts)
		}
		return rows, secErr
	}

	rows, err := s.primary.FilterBefore(id, filter, count, skip, store, opts)
	if err != nil {
		return nil, err
	}

	if s.shouldTriggerMigration(meta) {
		s.triggerMigration(partitionID, store)
	}

	return rows, nil
}

// FilterBeforeCount counts all documents before a specific ID matching a filter,
// routing to secondary once migrated.
func (s *ProgressiveMigrationStore) FilterBeforeCount(id string, filter map[string]interface{}, count int, skip int, store string, opts common.ObjectStoreOptions) (int64, error) {
	partitionID := s.partitionFor(store, "")
	meta, err := s.getPartitionMetadata(partitionID)
	if err != nil {
		return 0, err
	}
	if meta.Status == Migrated {
		n, secErr := s.secondary.FilterBeforeCount(id, filter, count, skip, store, opts)
		if isSecondaryReadFailure(secErr) {
			s.logger.Warn("falling back to primary store after secondary read failure", "op", "FilterBeforeCount", "store", store, "error", secErr)
			return s.primary.FilterBeforeCount(id, filter, count, skip, store, opts)
		}
		return n, secErr
	}
	return s.primary.FilterBeforeCount(id, filter, count, skip, store, opts)
}

// All retrieves all documents in a store.
func (s *ProgressiveMigrationStore) All(count int, skip int, store string) (common.ObjectRows, error) {
	partitionID := s.partitionFor(store, "")
	meta, err := s.getPartitionMetadata(partitionID)
	if err != nil {
		return nil, err
	}

	if meta.Status == Migrated {
		rows, secErr := s.secondary.All(count, skip, store)
		if isSecondaryReadFailure(secErr) {
			s.logger.Warn("falling back to primary store after secondary read failure", "op", "All", "store", store, "error", secErr)
			return s.primary.All(count, skip, store)
		}
		return rows, secErr
	}

	rows, err := s.primary.All(count, skip, store)
	if err != nil {
		return nil, err
	}

	if s.shouldTriggerMigration(meta) {
		s.triggerMigration(partitionID, store)
	}

	return rows, nil
}

// AllCursor retrieves all documents in a store using a cursor.
func (s *ProgressiveMigrationStore) AllCursor(store string) (common.ObjectRows, error) {
	return s.primary.AllCursor(store)
}

// Since retrieves all documents after a specific ID.
func (s *ProgressiveMigrationStore) Since(id string, count int, skip int, store string) (common.ObjectRows, error) {
	partitionID := s.partitionFor(store, "")
	meta, err := s.getPartitionMetadata(partitionID)
	if err != nil {
		return nil, err
	}

	if meta.Status == Migrated {
		rows, secErr := s.secondary.Since(id, count, skip, store)
		if isSecondaryReadFailure(secErr) {
			s.logger.Warn("falling back to primary store after secondary read failure", "op", "Since", "store", store, "error", secErr)
			return s.primary.Since(id, count, skip, store)
		}
		return rows, secErr
	}

	rows, err := s.primary.Since(id, count, skip, store)
	if err != nil {
		return nil, err
	}

	if s.shouldTriggerMigration(meta) {
		s.triggerMigration(partitionID, store)
	}

	return rows, nil
}

// Before retrieves all documents before a specific ID.
func (s *ProgressiveMigrationStore) Before(id string, count int, skip int, store string) (common.ObjectRows, error) {
	partitionID := s.partitionFor(store, "")
	meta, err := s.getPartitionMetadata(partitionID)
	if err != nil {
		return nil, err
	}

	if meta.Status == Migrated {
		rows, secErr := s.secondary.Before(id, count, skip, store)
		if isSecondaryReadFailure(secErr) {
			s.logger.Warn("falling back to primary store after secondary read failure", "op", "Before", "store", store, "error", secErr)
			return s.primary.Before(id, count, skip, store)
		}
		return rows, secErr
	}

	rows, err := s.primary.Before(id, count, skip, store)
	if err != nil {
		return nil, err
	}

	if s.shouldTriggerMigration(meta) {
		s.triggerMigration(partitionID, store)
	}

	return rows, nil
}

// AllWithinRange retrieves all documents within a range.
func (s *ProgressiveMigrationStore) AllWithinRange(filter map[string]interface{}, count int, skip int, store string, opts common.ObjectStoreOptions) (common.ObjectRows, error) {
	partitionID := s.partitionFor(store, "")
	meta, err := s.getPartitionMetadata(partitionID)
	if err != nil {
		return nil, err
	}

	if meta.Status == Migrated {
		rows, secErr := s.secondary.AllWithinRange(filter, count, skip, store, opts)
		if isSecondaryReadFailure(secErr) {
			s.logger.Warn("falling back to primary store after secondary read failure", "op", "AllWithinRange", "store", store, "error", secErr)
			return s.primary.AllWithinRange(filter, count, skip, store, opts)
		}
		return rows, secErr
	}

	rows, err := s.primary.AllWithinRange(filter, count, skip, store, opts)
	if err != nil {
		return nil, err
	}

	if s.shouldTriggerMigration(meta) {
		s.triggerMigration(partitionID, store)
	}

	return rows, nil
}

// GetByField retrieves a document by a specific field and value.
func (s *ProgressiveMigrationStore) GetByField(name, val, store string, dst interface{}) error {
	partitionID := s.partitionFor(store, "")
	meta, err := s.getPartitionMetadata(partitionID)
	if err != nil {
		return err
	}

	if meta.Status == Migrated {
		secErr := s.secondary.GetByField(name, val, store, dst)
		if isSecondaryReadFailure(secErr) {
			s.logger.Warn("falling back to primary store after secondary read failure", "op", "GetByField", "store", store, "error", secErr)
			return s.primary.GetByField(name, val, store, dst)
		}
		return secErr
	}

	err = s.primary.GetByField(name, val, store, dst)
	if err != nil {
		return err
	}

	if s.shouldTriggerMigration(meta) {
		s.triggerMigration(partitionID, store)
	}

	return nil
}

// FilterGet retrieves a single document matching a filter.
func (s *ProgressiveMigrationStore) FilterGet(filter map[string]interface{}, store string, dst interface{}, opts common.ObjectStoreOptions) error {
	partitionID := s.partitionFor(store, "")
	meta, err := s.getPartitionMetadata(partitionID)
	if err != nil {
		return err
	}

	if meta.Status == Migrated {
		secErr := s.secondary.FilterGet(filter, store, dst, opts)
		if isSecondaryReadFailure(secErr) {
			s.logger.Warn("falling back to primary store after secondary read failure", "op", "FilterGet", "store", store, "error", secErr)
			return s.primary.FilterGet(filter, store, dst, opts)
		}
		return secErr
	}

	err = s.primary.FilterGet(filter, store, dst, opts)
	if err != nil {
		return err
	}

	if s.shouldTriggerMigration(meta) {
		s.triggerMigration(partitionID, store)
	}

	return nil
}

// GetByFieldsByField retrieves a document by a specific field and value, selecting specific fields.
func (s *ProgressiveMigrationStore) GetByFieldsByField(name, val, store string, fields []string, dst interface{}) error {
	partitionID := s.partitionFor(store, "")
	meta, err := s.getPartitionMetadata(partitionID)
	if err != nil {
		return err
	}

	if meta.Status == Migrated {
		secErr := s.secondary.GetByFieldsByField(name, val, store, fields, dst)
		if isSecondaryReadFailure(secErr) {
			s.logger.Warn("falling back to primary store after secondary read failure", "op", "GetByFieldsByField", "store", store, "error", secErr)
			return s.primary.GetByFieldsByField(name, val, store, fields, dst)
		}
		return secErr
	}

	err = s.primary.GetByFieldsByField(name, val, store, fields, dst)
	if err != nil {
		return err
	}

	if s.shouldTriggerMigration(meta) {
		s.triggerMigration(partitionID, store)
	}

	return nil
}

// Get retrieves a document by its key.
func (s *ProgressiveMigrationStore) Get(key, store string, dst interface{}) error {
	partitionID := s.partitionFor(store, key)
	meta, err := s.getPartitionMetadata(partitionID)
	if err != nil {
		return err
	}

	if meta.Status == Migrated {
		secErr := s.secondary.Get(key, store, dst)
		if isSecondaryReadFailure(secErr) {
			s.logger.Warn("falling back to primary store after secondary read failure", "op", "Get", "store", store, "key", key, "error", secErr)
			return s.primary.Get(key, store, dst)
		}
		return secErr
	}

	err = s.primary.Get(key, store, dst)
	if err != nil {
		return err
	}

	if s.shouldTriggerMigration(meta) {
		s.triggerMigration(partitionID, store)
	}

	return nil
}

func (s *ProgressiveMigrationStore) shouldTriggerMigration(meta PartitionMetadata) bool {
	switch meta.Status {
	case Migrated:
		return false
	case NotMigrated:
		return true
	case MigrationFailed:
		cooldown := s.getRetryCooldown()
		return meta.UpdatedAt.IsZero() || time.Since(meta.UpdatedAt) >= cooldown
	case MigrationInProgress:
		lease := s.getLeaseTimeout()
		return !meta.UpdatedAt.IsZero() && time.Since(meta.UpdatedAt) >= lease
	default:
		return false
	}
}

// triggerMigration deduplicates and non-blockingly enqueues a migration job.
func (s *ProgressiveMigrationStore) triggerMigration(partitionID, tableName string) {
	if s.ctx.Err() != nil {
		return
	}
	if _, loaded := s.inFlight.LoadOrStore(partitionID, struct{}{}); loaded {
		return
	}
	job := &migrationJob{
		store:       s,
		partitionID: partitionID,
		tableName:   tableName,
	}
	if s.migrationJobHook != nil {
		s.migrationJobHook(job)
	}
	s.closeMu.RLock()
	if s.closed {
		s.closeMu.RUnlock()
		s.inFlight.Delete(partitionID)
		return
	}
	select {
	case s.pendingJobs <- job:
		s.closeMu.RUnlock()
	default:
		s.closeMu.RUnlock()
		s.inFlight.Delete(partitionID)
		s.logger.Warn("migration job queue full; dropping trigger", "partition", partitionID, "store", tableName)
	}
}

func (s *ProgressiveMigrationStore) getPartitionMetadata(partitionID string) (PartitionMetadata, error) {
	var metadata PartitionMetadata
	err := s.metadata.Get(partitionID, migrationStatusTable, &metadata)
	if err != nil {
		if errors.Is(err, common.ErrNotFound) {
			return PartitionMetadata{
				ID:     partitionID,
				Status: NotMigrated,
			}, nil
		}
		return PartitionMetadata{}, err
	}
	if metadata.ID == "" {
		metadata.ID = partitionID
	}
	return metadata, nil
}

func (s *ProgressiveMigrationStore) savePartitionMetadata(meta PartitionMetadata) error {
	meta.UpdatedAt = time.Now().UTC()
	_, err := s.metadata.Save(meta.ID, migrationStatusTable, &meta)
	return err
}

// migratePartition migrates a partition from the primary to the secondary store.
func (s *ProgressiveMigrationStore) migratePartition(
	partitionID, tableName string,
	done chan bool,
	migrationStarted chan<- struct{},
	resumeMigration <-chan struct{},
) {
	defer s.inFlight.Delete(partitionID)
	defer func() {
		if done != nil {
			done <- true
		}
	}()

	mu := s.getPartitionLock(partitionID)
	mu.Lock()
	defer mu.Unlock()

	// Load existing metadata BEFORE updating status so LastMigratedKey is preserved.
	meta, err := s.getPartitionMetadata(partitionID)
	if err != nil {
		s.logger.Error("failed to get partition metadata before migration", "error", err, "partition", partitionID)
		return
	}

	if tableName == "" {
		tableName = meta.Store
	}
	if tableName == "" {
		tableName = partitionID
	}

	if meta.Status == Migrated {
		return
	}
	if meta.Status == MigrationInProgress && !meta.UpdatedAt.IsZero() && time.Since(meta.UpdatedAt) < s.getLeaseTimeout() {
		return
	}

	lastMigratedKey := meta.LastMigratedKey
	attempts := meta.Attempts + 1

	inProgressMeta := PartitionMetadata{
		ID:              partitionID,
		Store:           tableName,
		Status:          MigrationInProgress,
		LastMigratedKey: lastMigratedKey,
		Attempts:        attempts,
	}
	if err := s.savePartitionMetadata(inProgressMeta); err != nil {
		s.logger.Error("failed to set partition status to InProgress", "error", err, "partition", partitionID)
		return
	}

	fail := func(cause error) {
		s.logger.Error("migration failed for partition", "error", cause, "partition", partitionID, "store", tableName, "lastMigratedKey", lastMigratedKey)
		failMeta := PartitionMetadata{
			ID:              partitionID,
			Store:           tableName,
			Status:          MigrationFailed,
			LastMigratedKey: lastMigratedKey,
			LastError:       cause.Error(),
			Attempts:        attempts,
		}
		if saveErr := s.savePartitionMetadata(failMeta); saveErr != nil {
			s.logger.Error("failed to persist MigrationFailed status", "error", saveErr, "partition", partitionID)
		}
	}

	tracker := s.beginMutationTracking(tableName)
	defer s.endMutationTracking(tableName)

	signalAndWait := func() {
		if migrationStarted != nil {
			close(migrationStarted)
			migrationStarted = nil
		}
		if resumeMigration != nil {
			<-resumeMigration
			resumeMigration = nil
		}
	}

	if lastMigratedKey == "" {
		rows, err := s.primary.AllCursor(tableName)
		if err != nil {
			fail(fmt.Errorf("AllCursor: %w", err))
			return
		}

		signalAndWait()

		batch := make([]interface{}, 0, s.batchSize)
		batchLastKey := lastMigratedKey
		for {
			var entry map[string]interface{}
			hasNext, err := rows.Next(&entry)
			if err != nil {
				if errors.Is(err, common.ErrEOF) {
					break
				}
				rows.Close()
				fail(fmt.Errorf("cursor Next: %w", err))
				return
			}
			if !hasNext {
				break
			}

			batch = append(batch, entry)
			if id := extractID(entry); id != "" {
				batchLastKey = id
			}

			if len(batch) >= s.batchSize {
				filtered := tracker.filterBatch(batch)
				if len(filtered) > 0 {
					if _, err := s.secondary.BatchInsert(filtered, tableName, nil); err != nil {
						rows.Close()
						fail(fmt.Errorf("BatchInsert: %w", err))
						return
					}
				}
				lastMigratedKey = batchLastKey
				checkpoint := PartitionMetadata{
					ID:              partitionID,
					Store:           tableName,
					Status:          MigrationInProgress,
					LastMigratedKey: lastMigratedKey,
					Attempts:        attempts,
				}
				if err := s.savePartitionMetadata(checkpoint); err != nil {
					rows.Close()
					fail(fmt.Errorf("checkpoint: %w", err))
					return
				}
				batch = batch[:0]
			}
		}
		rows.Close()

		if len(batch) > 0 {
			filtered := tracker.filterBatch(batch)
			if len(filtered) > 0 {
				if _, err := s.secondary.BatchInsert(filtered, tableName, nil); err != nil {
					fail(fmt.Errorf("final BatchInsert: %w", err))
					return
				}
			}
			lastMigratedKey = batchLastKey
			checkpoint := PartitionMetadata{
				ID:              partitionID,
				Store:           tableName,
				Status:          MigrationInProgress,
				LastMigratedKey: lastMigratedKey,
				Attempts:        attempts,
			}
			if err := s.savePartitionMetadata(checkpoint); err != nil {
				fail(fmt.Errorf("final checkpoint: %w", err))
				return
			}
		}
	} else {
		signalAndWait()

		for {
			if s.ctx.Err() != nil {
				fail(s.ctx.Err())
				return
			}
			rows, err := s.primary.Since(lastMigratedKey, s.batchSize+1, 0, tableName)
			if err != nil {
				fail(fmt.Errorf("Since(%s): %w", lastMigratedKey, err))
				return
			}

			rawCount := 0
			newEntries := make([]interface{}, 0, s.batchSize)
			pageLastKey := ""
			for {
				var entry map[string]interface{}
				hasNext, err := rows.Next(&entry)
				if err != nil {
					if errors.Is(err, common.ErrEOF) {
						break
					}
					rows.Close()
					fail(fmt.Errorf("resume cursor Next: %w", err))
					return
				}
				if !hasNext {
					break
				}
				rawCount++
				id := extractID(entry)
				if id != "" && id == lastMigratedKey {
					continue
				}
				newEntries = append(newEntries, entry)
				if id != "" {
					pageLastKey = id
				}
			}
			rows.Close()

			if len(newEntries) == 0 {
				break
			}
			if pageLastKey == "" || pageLastKey == lastMigratedKey {
				fail(errors.New("resume cursor did not advance"))
				return
			}

			filtered := tracker.filterBatch(newEntries)
			if len(filtered) > 0 {
				if _, err := s.secondary.BatchInsert(filtered, tableName, nil); err != nil {
					fail(fmt.Errorf("resume BatchInsert: %w", err))
					return
				}
			}

			lastMigratedKey = pageLastKey
			checkpoint := PartitionMetadata{
				ID:              partitionID,
				Store:           tableName,
				Status:          MigrationInProgress,
				LastMigratedKey: lastMigratedKey,
				Attempts:        attempts,
			}
			if err := s.savePartitionMetadata(checkpoint); err != nil {
				fail(fmt.Errorf("resume checkpoint: %w", err))
				return
			}

			if rawCount < s.batchSize+1 && len(newEntries) < s.batchSize {
				break
			}
		}
	}

	// Drain any concurrent mutations captured while scanning.
	dirtyKeys, deletedKeys, filterMutated := tracker.drain()
	if filterMutated {
		lastMigratedKey = ""
		fail(errors.New("concurrent filter mutation during migration; retry required"))
		return
	}

	for _, k := range deletedKeys {
		if err := s.secondary.Delete(k, tableName); err != nil && !errors.Is(err, common.ErrNotFound) {
			fail(fmt.Errorf("drain delete %s: %w", k, err))
			return
		}
		s.clearReconciliationEntry(tableName, k)
	}

	for _, k := range dirtyKeys {
		var doc interface{}
		err := s.primary.Get(k, tableName, &doc)
		if errors.Is(err, common.ErrNotFound) {
			if delErr := s.secondary.Delete(k, tableName); delErr != nil && !errors.Is(delErr, common.ErrNotFound) {
				fail(fmt.Errorf("drain missing key delete %s: %w", k, delErr))
				return
			}
			s.clearReconciliationEntry(tableName, k)
			continue
		}
		if err != nil {
			fail(fmt.Errorf("drain read %s: %w", k, err))
			return
		}
		if _, saveErr := s.secondary.Save(k, tableName, doc); saveErr != nil {
			fail(fmt.Errorf("drain save %s: %w", k, saveErr))
			return
		}
		s.clearReconciliationEntry(tableName, k)
	}

	// Validate before flipping reads to secondary.
	if err := s.validatePartition(partitionID, tableName); err != nil {
		fail(fmt.Errorf("validation: %w", err))
		return
	}

	doneMeta := PartitionMetadata{
		ID:              partitionID,
		Store:           tableName,
		Status:          Migrated,
		LastMigratedKey: "",
		Attempts:        attempts,
	}
	if err := s.savePartitionMetadata(doneMeta); err != nil {
		s.logger.Error("failed to set partition status to Migrated", "error", err, "partition", partitionID)
		return
	}
	s.logger.Info("migration completed for partition", "partition", partitionID, "store", tableName)
}

func (s *ProgressiveMigrationStore) validatePartition(_, tableName string) error {
	pending, err := s.hasPendingReconciliation(tableName)
	if err != nil {
		return fmt.Errorf("check reconciliation queue: %w", err)
	}
	if pending {
		return fmt.Errorf("pending reconciliation entries for store %s", tableName)
	}

	primaryCount, err := countStoreDocs(s.primary, tableName)
	if err != nil {
		return fmt.Errorf("primary count for %s: %w", tableName, err)
	}
	secondaryCount, err := countStoreDocs(s.secondary, tableName)
	if err != nil {
		return fmt.Errorf("secondary count for %s: %w", tableName, err)
	}
	if secondaryCount < primaryCount {
		return fmt.Errorf("validation count mismatch for %s: primary=%d secondary=%d", tableName, primaryCount, secondaryCount)
	}
	return nil
}

func countStoreDocs(st common.ObjectStore, table string) (int64, error) {
	if cs, ok := st.(countableStore); ok {
		return cs.Count(table)
	}
	n, err := st.FilterCount(map[string]interface{}{}, table, nil)
	if errors.Is(err, common.ErrNotFound) {
		return 0, nil
	}
	return n, err
}

func (s *ProgressiveMigrationStore) enqueueReconciliation(store, key, op string, filter map[string]interface{}, origErr error) {
	id := fmt.Sprintf("%s:%s", store, key)
	if key == "" {
		id = fmt.Sprintf("%s:%s:%d", store, op, time.Now().UnixNano())
	}
	entry := ReconciliationEntry{
		ID:        id,
		Store:     store,
		Key:       key,
		Op:        op,
		Filter:    filter,
		Attempts:  0,
		LastError: origErr.Error(),
		CreatedAt: time.Now().UTC(),
	}
	if _, err := s.metadata.Save(id, reconciliationQueueTable, &entry); err != nil {
		s.logger.Error("failed to enqueue reconciliation entry", "error", err, "store", store, "key", key, "op", op)
	}
}

func (s *ProgressiveMigrationStore) clearReconciliationEntry(store, key string) {
	if key == "" {
		return
	}
	id := fmt.Sprintf("%s:%s", store, key)
	if err := s.metadata.Delete(id, reconciliationQueueTable); err != nil && !errors.Is(err, common.ErrNotFound) {
		s.logger.Error("failed to clear reconciled entry after drain", "error", err, "id", id)
	}
}

func (s *ProgressiveMigrationStore) hasPendingReconciliation(tableName string) (bool, error) {
	rows, err := s.metadata.AllCursor(reconciliationQueueTable)
	if err != nil {
		if errors.Is(err, common.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	if rows == nil {
		return false, nil
	}
	defer rows.Close()

	for {
		var entry ReconciliationEntry
		hasNext, err := rows.Next(&entry)
		if err != nil {
			if errors.Is(err, common.ErrEOF) {
				return false, nil
			}
			return false, err
		}
		if !hasNext {
			return false, nil
		}
		if entry.Store == tableName {
			return true, nil
		}
	}
}

// ReconcileOnce replays queued secondary write failures from the primary store.
func (s *ProgressiveMigrationStore) ReconcileOnce() error {
	rows, err := s.metadata.AllCursor(reconciliationQueueTable)
	if err != nil {
		if errors.Is(err, common.ErrNotFound) {
			return nil
		}
		return err
	}
	if rows == nil {
		return nil
	}

	var entries []ReconciliationEntry
	for {
		var entry ReconciliationEntry
		hasNext, err := rows.Next(&entry)
		if err != nil {
			if errors.Is(err, common.ErrEOF) {
				break
			}
			rows.Close()
			return err
		}
		if !hasNext {
			break
		}
		entries = append(entries, entry)
	}
	rows.Close()

	for _, entry := range entries {
		if entry.Key != "" {
			var doc interface{}
			getErr := s.primary.Get(entry.Key, entry.Store, &doc)
			var replayErr error
			if errors.Is(getErr, common.ErrNotFound) {
				if delErr := s.secondary.Delete(entry.Key, entry.Store); delErr != nil && !errors.Is(delErr, common.ErrNotFound) {
					replayErr = delErr
				}
			} else if getErr != nil {
				replayErr = getErr
			} else {
				if _, saveErr := s.secondary.Save(entry.Key, entry.Store, doc); saveErr != nil {
					replayErr = saveErr
				}
			}

			if replayErr == nil {
				if delErr := s.metadata.Delete(entry.ID, reconciliationQueueTable); delErr != nil && !errors.Is(delErr, common.ErrNotFound) {
					s.logger.Error("failed to remove reconciled entry", "error", delErr, "id", entry.ID)
				}
				continue
			}

			entry.Attempts++
			entry.LastError = replayErr.Error()
			if _, saveErr := s.metadata.Save(entry.ID, reconciliationQueueTable, &entry); saveErr != nil {
				s.logger.Error("failed to update failed reconciliation entry", "error", saveErr, "id", entry.ID)
			}
			continue
		}

		// Filter-level op failed on secondary.
		partitionID := s.partitionFor(entry.Store, "")
		meta, err := s.getPartitionMetadata(partitionID)
		if err != nil {
			s.logger.Error("failed to read partition metadata during filter reconciliation", "error", err, "store", entry.Store)
			continue
		}
		switch meta.Status {
		case Migrated:
			resetMeta := PartitionMetadata{
				ID:              partitionID,
				Store:           entry.Store,
				Status:          NotMigrated,
				LastMigratedKey: "",
				LastError:       entry.LastError,
				Attempts:        meta.Attempts,
			}
			if err := s.savePartitionMetadata(resetMeta); err != nil {
				s.logger.Error("failed to reset partition after filter op failure", "error", err, "partition", partitionID)
				continue
			}
			if delErr := s.metadata.Delete(entry.ID, reconciliationQueueTable); delErr != nil && !errors.Is(delErr, common.ErrNotFound) {
				s.logger.Error("failed to remove filter reconciliation entry", "error", delErr, "id", entry.ID)
			}
			s.triggerMigration(partitionID, entry.Store)
		case NotMigrated, MigrationFailed:
			if delErr := s.metadata.Delete(entry.ID, reconciliationQueueTable); delErr != nil && !errors.Is(delErr, common.ErrNotFound) {
				s.logger.Error("failed to remove filter reconciliation entry", "error", delErr, "id", entry.ID)
			}
		case MigrationInProgress:
			// Leave in queue so validation blocks cutover until next pass.
		}
	}

	return nil
}

// StartReconciler periodically replays queued secondary write failures until
// ctx or the store is closed.
func (s *ProgressiveMigrationStore) StartReconciler(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	interval := s.getReconcileInterval()
	if interval <= 0 {
		interval = defaultReconcileInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			if err := s.ReconcileOnce(); err != nil {
				s.logger.Error("reconciliation pass failed", "error", err)
			}
		}
	}
}

// StartBackfill scans known migration metadata entries and triggers migration
// for partitions that are NotMigrated, Failed (past cooldown), or stale InProgress.
func (s *ProgressiveMigrationStore) StartBackfill(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.logger.Info("starting background backfill process")

	rows, err := s.metadata.AllCursor(migrationStatusTable)
	if err != nil {
		if !errors.Is(err, common.ErrNotFound) {
			s.logger.Error("failed to get cursor for backfill", "error", err)
		}
		return
	}
	if rows == nil {
		return
	}
	defer rows.Close()

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.ctx.Done():
			return
		default:
		}

		var metadata PartitionMetadata
		hasNext, err := rows.Next(&metadata)
		if err != nil {
			if errors.Is(err, common.ErrEOF) {
				s.logger.Info("no more partitions to backfill")
				break
			}
			s.logger.Error("cursor error during backfill", "error", err)
			return
		}
		if !hasNext {
			break
		}

		if s.shouldTriggerMigration(metadata) {
			tableName := metadata.Store
			if tableName == "" {
				tableName = metadata.ID
			}
			s.triggerMigration(metadata.ID, tableName)
		}
	}

	s.logger.Info("background backfill process completed")
}

// Close stops background loops, drains active migration workers, and then
// closes primary, secondary, and metadata stores.
func (s *ProgressiveMigrationStore) Close() {
	s.closeOnce.Do(func() {
		s.closeMu.Lock()
		s.closed = true
		close(s.pendingJobs)
		s.closeMu.Unlock()

		s.cancel()
		s.dispatcherWg.Wait()
		s.workerPool.Stop()

		s.primary.Close()
		s.secondary.Close()
		s.metadata.Close()
	})
}

// migrationJob represents a job to migrate a partition.
type migrationJob struct {
	store       *ProgressiveMigrationStore
	partitionID string
	tableName   string
	done        chan bool

	// For testing purposes
	migrationStarted chan<- struct{}
	resumeMigration  <-chan struct{}
}

// Execute executes the migration job.
func (j *migrationJob) Execute() {
	j.store.migratePartition(j.partitionID, j.tableName, j.done, j.migrationStarted, j.resumeMigration)
}

// GetTX retrieves an object from the store within a transaction.
func (s *ProgressiveMigrationStore) GetTX(key string, store string, dst interface{}, txn common.Transaction) error {
	primaryTxStore, ok := s.primary.(common.TransactionStore)
	if !ok {
		return errors.New("primary store does not support transactions")
	}
	return primaryTxStore.GetTX(key, store, dst, txn)
}

// SaveTX saves an object to the store within a transaction using dual-write.
func (s *ProgressiveMigrationStore) SaveTX(key string, store string, src interface{}, txn common.Transaction) error {
	primaryTxStore, ok := s.primary.(common.TransactionStore)
	if !ok {
		return errors.New("primary store does not support transactions")
	}
	secondaryTxStore, ok := s.secondary.(common.TransactionStore)
	if !ok {
		return errors.New("secondary store does not support transactions")
	}
	s.recordKeyWrite(store, key)
	if err := primaryTxStore.SaveTX(key, store, src, txn); err != nil {
		return err
	}

	if err := secondaryTxStore.SaveTX(key, store, src, txn); err != nil {
		s.logger.Error("failed to write to secondary store during SaveTX", "error", err, "key", key, "store", store)
		s.enqueueReconciliation(store, key, "save_tx", nil, err)
	}

	return nil
}

// DeleteTX deletes an object from the store within a transaction using dual-write.
func (s *ProgressiveMigrationStore) DeleteTX(key string, store string, tx common.Transaction) error {
	primaryTxStore, ok := s.primary.(common.TransactionStore)
	if !ok {
		return errors.New("primary store does not support transactions")
	}
	secondaryTxStore, ok := s.secondary.(common.TransactionStore)
	if !ok {
		return errors.New("secondary store does not support transactions")
	}
	s.recordKeyDelete(store, key)
	if err := primaryTxStore.DeleteTX(key, store, tx); err != nil {
		return err
	}

	if err := secondaryTxStore.DeleteTX(key, store, tx); err != nil && !errors.Is(err, common.ErrNotFound) {
		s.logger.Error("failed to write to secondary store during DeleteTX", "error", err, "key", key, "store", store)
		s.enqueueReconciliation(store, key, "delete_tx", nil, err)
	}

	return nil
}

// FilterGetTX retrieves an object from the store within a transaction based on a filter.
func (s *ProgressiveMigrationStore) FilterGetTX(filter map[string]interface{}, store string, dst interface{}, opts common.ObjectStoreOptions, tx common.Transaction) error {
	primaryTxStore, ok := s.primary.(common.TransactionStore)
	if !ok {
		return errors.New("primary store does not support transactions")
	}
	return primaryTxStore.FilterGetTX(filter, store, dst, opts, tx)
}

// BatchInsertTX inserts multiple objects into the store using dual-write.
func (s *ProgressiveMigrationStore) BatchInsertTX(data []interface{}, store string, opts common.ObjectStoreOptions, tx common.Transaction) (keys []string, err error) {
	primaryTxStore, ok := s.primary.(common.TransactionStore)
	if !ok {
		return nil, errors.New("primary store does not support transactions")
	}
	secondaryTxStore, ok := s.secondary.(common.TransactionStore)
	if !ok {
		return nil, errors.New("secondary store does not support transactions")
	}
	for _, item := range data {
		if id := extractID(item); id != "" {
			s.recordKeyWrite(store, id)
		}
	}
	keys, err = primaryTxStore.BatchInsertTX(data, store, opts, tx)
	if err != nil {
		return nil, err
	}
	for _, k := range keys {
		s.recordKeyWrite(store, k)
	}

	if _, err := secondaryTxStore.BatchInsertTX(data, store, opts, tx); err != nil {
		s.logger.Error("failed to write to secondary store during BatchInsertTX", "error", err, "store", store)
		if len(keys) > 0 {
			for _, k := range keys {
				s.enqueueReconciliation(store, k, "batch_insert_tx", nil, err)
			}
		} else {
			s.enqueueReconciliation(store, "", "batch_insert_tx", nil, err)
		}
	}

	return keys, nil
}

// UpdateTransaction starts an update transaction on the primary store.
func (s *ProgressiveMigrationStore) UpdateTransaction() common.Transaction {
	primaryTxStore, ok := s.primary.(common.TransactionStore)
	if !ok {
		return nil
	}
	return primaryTxStore.UpdateTransaction()
}

// FinishTransaction ends a transaction on the primary store.
func (s *ProgressiveMigrationStore) FinishTransaction(tx common.Transaction) error {
	primaryTxStore, ok := s.primary.(common.TransactionStore)
	if !ok {
		return errors.New("primary store does not support transactions")
	}
	return primaryTxStore.FinishTransaction(tx)
}
