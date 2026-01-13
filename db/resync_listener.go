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
	"fmt"
	"runtime/debug"
	"sort"
	"strings"

	"github.com/couchbase/cbgt"
	sgbucket "github.com/couchbase/sg-bucket"
	"github.com/couchbase/sync_gateway/base"
)

// resyncListener manages the distributed DCP feed for resync operations.
// ProcessFeedEvent is triggered for each feed event and invokes document resync.
type resyncListener struct {
	bucketName          string                                // Used for logging
	terminator          chan bool                             // Signal to stop the resync
	dbName              string                                // Used for naming the DCP feed
	bucket              base.Bucket                           // Bucket to stream DCP events from
	collections         map[uint32]DatabaseCollectionWithUser // Collections to resync, keyed by collection ID
	dbStats             *base.DatabaseStats                   // Database stats
	metadataKeys        *base.MetadataKeys
	cbgtContext         *base.CbgtContext // Handle to cbgt manager, cfg
	checkpointPrefix    string            // DCP checkpoint key prefix
	loggingCtx          context.Context   // Context for logging
	resyncDestKey       string            // cbgt index name
	resyncID            string            // Unique ID for this resync operation
	regenerateSequences bool              // Whether to regenerate sequence numbers
	useXattrs           bool              // Whether xattrs are enabled
	docsProcessed       *base.AtomicInt   // Counter for documents processed
	docsChanged         *base.AtomicInt   // Counter for documents changed
}

// NewResyncListener constructs a new resync listener for distributed resync.
func NewResyncListener(ctx context.Context, checkpointPrefix string, dbContext *DatabaseContext, resyncID string, regenerateSequences bool) *resyncListener {
	return &resyncListener{
		bucket:              dbContext.Bucket,
		bucketName:          dbContext.Bucket.GetName(),
		dbName:              dbContext.Name,
		dbStats:             dbContext.DbStats.Database(),
		checkpointPrefix:    checkpointPrefix,
		collections:         make(map[uint32]DatabaseCollectionWithUser),
		loggingCtx:          ctx,
		metadataKeys:        dbContext.MetadataKeys,
		terminator:          make(chan bool),
		resyncID:            resyncID,
		regenerateSequences: regenerateSequences,
		useXattrs:           dbContext.UseXattrs(),
		docsProcessed:       &base.AtomicInt{},
		docsChanged:         &base.AtomicInt{},
	}
}

// StartResyncFeed starts a distributed DCP feed for resync using CBGT for partition distribution.
func (rl *resyncListener) StartResyncFeed(dbContext *DatabaseContext, collectionIDs []uint32, numPartitions uint16) error {
	collectionNamesByScope := make(map[string][]string)
	var scopeName string

	if len(dbContext.Scopes) > 1 {
		return fmt.Errorf("multiple scopes not supported")
	}
	for sn := range dbContext.Scopes {
		scopeName = sn
	}

	// Build collection map for the specified collection IDs
	for _, collectionID := range collectionIDs {
		collection, ok := dbContext.CollectionByID[collectionID]
		if !ok {
			return fmt.Errorf("collection ID %d not found in database context", collectionID)
		}
		rl.collections[collectionID] = DatabaseCollectionWithUser{
			DatabaseCollection: collection,
			user:               nil, // admin
		}
		if rl.bucket.IsSupported(sgbucket.BucketStoreFeatureCollections) && !dbContext.OnlyDefaultCollection() {
			collectionNamesByScope[collection.ScopeName] = append(collectionNamesByScope[collection.ScopeName], collection.Name)
		}
	}
	sort.Strings(collectionNamesByScope[scopeName])

	// Generate unique dest key for this resync operation
	rl.resyncDestKey = base.ResyncDestKey(rl.dbName, rl.resyncID)

	base.InfofCtx(rl.loggingCtx, base.KeyDCP, "Attempting to start distributed resync DCP feed %v...", base.MD(rl.resyncDestKey))

	// Store the listener in global map for retrieval by cbgt during index registration
	base.StoreResyncDestFactory(rl.loggingCtx, rl.resyncDestKey, rl.NewResyncDest)

	// Start sharded DCP feed using CBGT
	base.InfofCtx(rl.loggingCtx, base.KeyAll, "Starting distributed resync DCP feed for bucket: %q, resyncID: %s", base.UD(rl.bucket.GetName()), rl.resyncID)

	cbStore, ok := base.AsCouchbaseBucketStore(rl.bucket)
	if !ok {
		return fmt.Errorf("distributed resync requires a Couchbase Server bucket")
	}

	var err error
	rl.cbgtContext, err = base.StartShardedResyncDCPFeed(
		rl.loggingCtx,
		dbContext.Name,
		dbContext.Options.GroupID,
		dbContext.UUID,
		dbContext.Heartbeater,
		rl.bucket,
		cbStore.GetSpec(),
		scopeName,
		collectionNamesByScope[scopeName],
		numPartitions,
		dbContext.CfgSG,
		rl.resyncID,
		rl.resyncDestKey,
	)
	return err
}

// ProcessFeedEvent is invoked for each mutation or delete event from the DCP feed.
// It processes documents through the sync function for resync.
func (rl *resyncListener) ProcessFeedEvent(event sgbucket.FeedEvent) bool {
	ctx := rl.loggingCtx
	docID := string(event.Key)
	resyncLoggingID := "DistributedResync: " + rl.resyncID

	defer func() {
		if r := recover(); r != nil {
			base.PanicRecoveryfCtx(ctx, "[%s] Unexpected panic resyncing document %s - skipping: \n %s", resyncLoggingID, base.UD(docID), debug.Stack())
		}
	}()

	shouldPersistCheckpoint := true

	// Ignore non-mutation/deletion events
	if event.Opcode != sgbucket.FeedOpMutation && event.Opcode != sgbucket.FeedOpDeletion {
		return shouldPersistCheckpoint
	}

	base.TracefCtx(ctx, base.KeyAll, "[%s] Received DCP event %d for doc %v", resyncLoggingID, event.Opcode, base.UD(docID))

	// Ignore documents without xattrs if possible
	if rl.useXattrs && event.DataType&base.MemcachedDataTypeXattr == 0 {
		return shouldPersistCheckpoint
	}

	// Don't process raw binary docs or empty bodies (tombstones)
	if event.DataType == base.MemcachedDataTypeRaw || len(event.Value) == 0 {
		return shouldPersistCheckpoint
	}

	// Ignore internal sync documents
	if strings.HasPrefix(docID, base.SyncDocPrefix) {
		// Ignore all DCP checkpoints regardless of config group ID
		return !strings.HasPrefix(docID, base.DCPCheckpointRootPrefix)
	}

	collection, ok := rl.collections[event.CollectionID]
	if !ok {
		base.WarnfCtx(ctx, "[%s] Received resync event for unrecognized collection 0x%x", resyncLoggingID, event.CollectionID)
		return shouldPersistCheckpoint
	}
	collectionCtx := collection.AddCollectionContext(ctx)

	// Update processed counter
	rl.docsProcessed.Add(1)
	rl.dbStats.ResyncNumProcessed.Add(1)
	collection.collectionStats.ResyncNumProcessed.Add(1)

	// Get document from feed event
	doc, err := bucketDocumentFromFeed(event)
	if err != nil {
		base.WarnfCtx(collectionCtx, "[%s] Error getting document from DCP event for doc %q: %v", resyncLoggingID, base.UD(docID), err)
		return shouldPersistCheckpoint
	}

	// Resync the document
	err = (&DatabaseCollectionWithUser{
		DatabaseCollection: collection.DatabaseCollection,
	}).ResyncDocument(collectionCtx, docID, doc, rl.regenerateSequences)

	if err == nil {
		rl.docsChanged.Add(1)
		rl.dbStats.ResyncNumChanged.Add(1)
		collection.collectionStats.ResyncNumChanged.Add(1)
	} else if err != base.ErrUpdateCancel {
		base.WarnfCtx(collectionCtx, "[%s] Error updating doc %q: %v", resyncLoggingID, base.UD(docID), err)
	}

	return shouldPersistCheckpoint
}

// NewResyncDest creates a new cbgt.Dest for resync processing.
func (rl *resyncListener) NewResyncDest(janitorRollback func()) (cbgt.Dest, error) {
	callback := rl.ProcessFeedEvent

	maxVbNo, err := rl.bucket.GetMaxVbno()
	if err != nil {
		return nil, err
	}

	// Reuse import feed stats map for resync DCP stats (both are DCP-based operations)
	resyncFeedStatsMap := rl.dbStats.ImportFeedMapStats

	resyncDest, _, err := base.NewDCPDest(
		rl.loggingCtx,
		callback,
		rl.bucket,
		maxVbNo,
		true, // persistCheckpoints
		resyncFeedStatsMap.Map,
		base.DCPResyncFeedID,
		nil, // partition stat not needed for resync
		rl.checkpointPrefix,
		rl.metadataKeys,
	)
	if err != nil {
		return nil, err
	}

	return resyncDest, nil
}

// Stop stops the resync listener and cleans up resources.
func (rl *resyncListener) Stop() {
	if rl != nil {
		if rl.cbgtContext != nil {
			rl.cbgtContext.Stop()

			// Remove entry from global dest factory directory
			base.RemoveResyncDestFactory(rl.resyncDestKey)
		}
		close(rl.terminator)
	}
}

// GetDocsProcessed returns the number of documents processed.
func (rl *resyncListener) GetDocsProcessed() int64 {
	return rl.docsProcessed.Value()
}

// GetDocsChanged returns the number of documents changed.
func (rl *resyncListener) GetDocsChanged() int64 {
	return rl.docsChanged.Value()
}

// GetPartitionCount returns the number of partitions currently assigned to this node.
func (rl *resyncListener) GetPartitionCount() int {
	if rl.cbgtContext == nil || rl.cbgtContext.Manager == nil {
		return 0
	}
	_, pindexes := rl.cbgtContext.Manager.CurrentMaps()
	return len(pindexes)
}
