//go:build !fstore

package storage

import "time"

// FStoreOptions mirrors the Linux FStore options so callers compile cleanly without CGO.
type FStoreOptions struct {
	Master         string
	HotPool        string
	ColdPool       string
	ConnectTimeout time.Duration
	Timeout        time.Duration
	MaxPending     int
}

func OpenFStore(_ FStoreOptions) (Backend, error) {
	return nil, ErrFStoreDisabled
}
