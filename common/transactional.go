package common

// TxWriter exposes the write operations available inside a single database
// transaction. Stores that can run multiple writes atomically implement
// TransactionalStore and pass a TxWriter to the callback.
type TxWriter interface {
	BatchInsert(data []interface{}, store string, opts ObjectStoreOptions) (keys []string, err error)
	FilterDelete(filter map[string]interface{}, store string, opts ObjectStoreOptions) error
}

// TransactionalStore is implemented by stores that support executing multiple
// store writes inside one transaction.
type TransactionalStore interface {
	WithTx(fn func(tx TxWriter) error) error
}
