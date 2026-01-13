/*
Copyright 2024-Present Couchbase, Inc.

Use of this software is governed by the Business Source License included in
the file licenses/BSL-Couchbase.txt.  As of the Change Date specified in that
file, in accordance with the Business Source License, use of this software will
be governed by the Apache License, Version 2.0, included in the file
licenses/APL2.txt.
*/

package db

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/couchbase/cbgt"
	"github.com/couchbase/sync_gateway/base"
)

// registerResyncPindexImplMutex locks access to cbgt.RegisterPIndexImplType for resync.
var registerResyncPindexImplMutex = sync.Mutex{}

// RegisterResyncPindexImpl registers the PIndex type definition for resync.
// This is invoked by cbgt when a PIndex (collection of vbuckets) is assigned to this node.
func RegisterResyncPindexImpl(ctx context.Context, configGroup string) {
	registerResyncPindexImplMutex.Lock()
	defer registerResyncPindexImplMutex.Unlock()

	// Since RegisterPIndexImplType is a global var without synchronization, index type needs to be
	// config group scoped. The associated resyncListener within the context is retrieved based on the
	// dbname in the index params
	pIndexType := base.CBGTIndexTypeSyncGatewayResync + configGroup
	base.InfofCtx(ctx, base.KeyDCP, "Registering Resync PindexImplType for %s", pIndexType)
	cbgt.RegisterPIndexImplType(pIndexType,
		&cbgt.PIndexImplType{
			New:       getNewResyncPIndexImplType(ctx),
			Open:      OpenResyncPIndexImpl,
			OpenUsing: getOpenResyncPIndexImplUsing(ctx),
			Description: "general/syncGateway-resync " +
				" - distributed resync processing for sync gateway",
		})
}

// getResyncDest looks up the resyncListener for the dbName specified in the index params
func getResyncDest(ctx context.Context, indexParams string, restart func()) (cbgt.Dest, error) {

	var outerParams struct {
		Params string `json:"params"`
	}
	err := base.JSONUnmarshal([]byte(indexParams), &outerParams)
	if err != nil {
		return nil, fmt.Errorf("error unmarshalling cbgt index params outer: %w", err)
	}

	var sgIndexParams base.SGFeedIndexParams
	err = base.JSONUnmarshal([]byte(outerParams.Params), &sgIndexParams)
	if err != nil {
		return nil, fmt.Errorf("error unmarshalling dbname from cbgt index params: %w", err)
	}

	base.DebugfCtx(ctx, base.KeyDCP, "Fetching resync dest for %v", base.MD(sgIndexParams.DestKey))
	destFactory, fetchErr := base.FetchResyncDestFactory(sgIndexParams.DestKey)
	if fetchErr != nil {
		return nil, fmt.Errorf("error retrieving resync listener for indexParams %v: %v", indexParams, fetchErr)
	}
	return destFactory(restart)
}

func getNewResyncPIndexImplType(ctx context.Context) func(indexType, indexParams, path string, restart func()) (cbgt.PIndexImpl, cbgt.Dest, error) {
	// NewResyncPIndexImpl is called when the node is first added to the cbgt cfg. On a node restart,
	// OpenResyncPindexImplUsing is called.
	newResyncPIndexImpl := func(indexType, indexParams, path string, restart func()) (cbgt.PIndexImpl, cbgt.Dest, error) {
		defer base.FatalPanicHandler()

		resyncDest, err := getResyncDest(ctx, indexParams, restart)
		if err != nil {
			// This error can occur when a stale index definition hasn't yet been removed from the plan (e.g. on update to db config)
			base.InfofCtx(ctx, base.KeyDCP, "No resyncDest found for indexParams - usually an obsolete index pending removal. %v", err)
		}
		return nil, resyncDest, err
	}
	return newResyncPIndexImpl
}

// OpenResyncPIndexImpl is required to have an implementation from cbgt.PIndexImplType.Open.
// When this function fails, PIndexImplType will fall back to using PIndexImplType.OpenUsing
func OpenResyncPIndexImpl(indexType, path string, restart func()) (cbgt.PIndexImpl, cbgt.Dest, error) {
	return nil, nil, errors.New("Open PIndexImpl not supported for resync - must provide index params")
}

func getOpenResyncPIndexImplUsing(ctx context.Context) func(indexType, indexParams, path string, restart func()) (cbgt.PIndexImpl, cbgt.Dest, error) {

	openResyncPIndexImplUsing := func(indexType, path, indexParams string, restart func()) (cbgt.PIndexImpl, cbgt.Dest, error) {
		resyncDest, err := getResyncDest(ctx, indexParams, restart)
		return nil, resyncDest, err
	}
	return openResyncPIndexImplUsing
}
