//go:build !fstore || !fha

package authority

import (
	"context"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

type FHAOptions struct {
	Master                 string
	ShardID                uint32
	Provision              bool
	Bootstrap              bool
	Group                  string
	NodeID                 string
	Address                string
	Voters                 [5]string
	AutoElection           bool
	AutoCheckpointInterval time.Duration
	RPCTimeout             time.Duration
	OnLeadershipLost       func()
}

func NewFHA(_ context.Context, _ FHAOptions) (Authority, error) {
	return nil, storage.ErrFStoreDisabled
}
