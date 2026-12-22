// Copyright 2023-Present Couchbase, Inc.
//
// Use of this software is governed by the Business Source License included
// in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
// in that file, in accordance with the Business Source License, use of this
// software will be governed by the Apache License, Version 2.0, included in
// the file licenses/APL2.txt.

package rosmar

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	sgbucket "github.com/couchbase/sg-bucket"
)

func (bucket *Bucket) String() string {
	return fmt.Sprintf("B#%d", bucket.serial)
}

//////// Interface BucketStore

// The URL used to open the bucket.
func (bucket *Bucket) GetURL() string { return bucket.url }

// The bucket's name. This defaults to the last path component of the URL.
func (bucket *Bucket) GetName() string { return bucket.name }

// Renames the bucket. This doesn't affect its URL, only the value returned by GetName.
func (bucket *Bucket) setName(name string) error {
	info("Bucket %s is now named %q", bucket, name)
	_, err := bucket.db().Exec(`UPDATE bucket SET name=?1`, name)
	if err == nil {
		bucket.name = name
	}
	return err
}

// The universally unique ID given the bucket when it was created.
func (bucket *Bucket) UUID(_ context.Context) (string, error) {
	var uuid string
	row := bucket.db().QueryRow(`SELECT uuid FROM bucket;`)
	err := scan(row, &uuid)
	return uuid, err
}

// Closes a bucket.
func (bucket *Bucket) Close(_ context.Context) {
	traceEnter("Bucket.Close", "%s", bucket)

	err := unregisterBucket(bucket)
	if err != nil {
		warn("Error closing bucket %s: %v", bucket, err)
	}

	bucket.mutex.Lock()
	defer bucket.mutex.Unlock()

	bucket._closed = true
}

// _closeSqliteDB closes the underlying sqlite database and shuts down dcpFeeds. Must have a lock to call this function.
func (bucket *Bucket) _closeSqliteDB() error {
	// Feeds are shared by all copies, and may be on collections this copy never opened.
	for id := range bucket.collectionFeeds {
		bucket._stopFeeds(id, ErrBucketClosed)
	}
	if bucket.sqliteDB == nil {
		return nil
	}
	bucket.collections = nil
	return bucket.sqliteDB.Close()
}

// Closes a bucket and deletes its directory and files (unless it's in-memory.)
func (bucket *Bucket) CloseAndDelete(ctx context.Context) error {
	err := bucket.close()
	if err != nil {
		return err
	}
	return deleteBucket(ctx, bucket)
}

// close a bucket, but doesn't delete its directory or files.
func (bucket *Bucket) close() error {
	bucket.expManager.stop()
	bucket.mutex.Lock()
	defer bucket.mutex.Unlock()
	defer func() { bucket._closed = true }()
	return bucket._closeSqliteDB()
}

func (bucket *Bucket) IsSupported(feature sgbucket.BucketStoreFeature) bool {
	switch feature {
	case sgbucket.BucketStoreFeatureCollections:
		return true
	case sgbucket.BucketStoreFeatureSubdocOperations:
		return true
	case sgbucket.BucketStoreFeatureXattrs:
		return true
	case sgbucket.BucketStoreFeatureCrc32cMacroExpansion:
		return true
	case sgbucket.BucketStoreFeaturePreserveExpiry:
		return true
	case sgbucket.BucketStoreFeatureN1ql:
		return false
	case sgbucket.BucketStoreFeatureMultiXattrSubdocOperations:
		return true
	case sgbucket.BucketStoreFeatureSystemCollections:
		return true
	case sgbucket.BucketStoreFeatureRangeScan:
		return true
	default:
		return false
	}
}

func (bucket *Bucket) GetMaxVbno(_ context.Context) (uint16, error) {
	return kNumVbuckets, nil
}

//////// DATA STORES:

var defaultDataStoreName = sgbucket.DataStoreNameImpl{
	Scope:      sgbucket.DefaultScope,
	Collection: sgbucket.DefaultCollection,
}

// Row id of the default collection: the schema creates it first, and ids are never reused.
const defaultCollectionID CollectionID = 1

var mobileSystemDataStoreName = sgbucket.DataStoreNameImpl{
	Scope:      sgbucket.MobileSystemScope,
	Collection: sgbucket.MobileSystemCollection,
}

func validateName(name sgbucket.DataStoreName) (sgbucket.DataStoreNameImpl, error) {
	return sgbucket.NewValidDataStoreName(name.ScopeName(), name.CollectionName())
}

// DefaultDataStore returns the default collection. If it was dropped, the result is a handle on the missing
// collection, as with Couchbase Server: reads find no documents and writes return an error.
func (bucket *Bucket) DefaultDataStore(_ context.Context) sgbucket.DataStore {
	traceEnter("DefaultDataStore", "%s", bucket)
	collection, err := bucket.getCollection(defaultDataStoreName)
	if _, ok := errors.AsType[sgbucket.MissingError](err); ok {
		return newCollection(bucket, defaultDataStoreName, defaultCollectionID)
	} else if err != nil {
		warn("DefaultDataStore() ->  %v", err)
		return nil
	}
	return collection
}

func (bucket *Bucket) MobileSystemDataStore(_ context.Context) sgbucket.DataStore {
	traceEnter("MobileSystemDataStore", "%s", bucket)
	collection, err := bucket.getOrCreateCollection(mobileSystemDataStoreName, true)
	if err != nil {
		warn("MobileSystemDataStore() ->  %v", err)
		return nil
	}
	return collection
}

func (bucket *Bucket) NamedDataStore(_ context.Context, name sgbucket.DataStoreName) (sgbucket.DataStore, error) {
	traceEnter("NamedDataStore", "%s.%s", bucket, name)
	sc, err := validateName(name)
	if err != nil {
		warn("NamedDataStore(%q) -> %v", name, err)
		return nil, err
	}

	collection, err := bucket.getOrCreateCollection(sc, true)
	if err != nil {
		err = fmt.Errorf("unable to retrieve NamedDataStore for rosmar Bucket: %v", err)
		warn("NamedDataStore(%q) -> %v", name, err)
		return nil, err
	}
	return collection, nil
}

func (bucket *Bucket) CreateDataStore(_ context.Context, name sgbucket.DataStoreName) error {
	traceEnter("CreateDataStore", "%s.%s", bucket, name)
	sc, err := validateName(name)
	if err != nil {
		return err
	}
	_, err = bucket.createCollection(sc)
	return err
}

// DropDataStore deletes a collection and its documents. Dropping the default collection is permanent.
func (bucket *Bucket) DropDataStore(_ context.Context, name sgbucket.DataStoreName) error {
	traceEnter("DropDataStore", "%s.%s", bucket, name)
	sc, err := validateName(name)
	if err != nil {
		return err
	}
	return bucket.dropCollection(sc)
}

// ListDataStores returns a list of the names of all data stores in the bucket.
func (bucket *Bucket) ListDataStores(_ context.Context) (result []sgbucket.DataStoreName, err error) {
	traceEnter("ListDataStores", "%s", bucket)
	defer func() { traceExit("ListDataStores", err, "%v", result) }()
	rows, err := bucket.db().Query(`SELECT id, scope, name FROM collections ORDER BY id`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var id CollectionID
		var scope, name string
		if err := rows.Scan(&id, &scope, &name); err != nil {
			return nil, err
		}
		if scope == sgbucket.MobileSystemScope {
			// skip listing _system._mobile in available data stores
			continue
		}
		result = append(result, sgbucket.DataStoreNameImpl{Scope: scope, Collection: name})
	}
	err = rows.Close()
	return
}

//////// COLLECTION INTERNALS:

func (bucket *Bucket) _getCollectionID(scope, collection string) (id CollectionID, err error) {
	row := bucket._db().QueryRow(`SELECT id FROM collections WHERE scope=?1 AND name=?2`, scope, collection)
	err = scan(row, &id)
	return
}

func (bucket *Bucket) createCollection(name sgbucket.DataStoreNameImpl) (*Collection, error) {
	bucket.mutex.Lock()
	defer bucket.mutex.Unlock()

	return bucket._createCollection(name)
}

// caller must hold bucket mutex
func (bucket *Bucket) _createCollection(name sgbucket.DataStoreNameImpl) (*Collection, error) {
	if name.IsDefault() {
		return nil, errors.New("default collection cannot be created")
	}
	result, err := bucket._db().Exec(`INSERT INTO collections (scope, name) VALUES (?, ?)`, name.Scope, name.Collection)
	if err != nil {
		return nil, err
	}
	collectionID, err := result.LastInsertId()
	if err != nil {
		return nil, err
	}
	return bucket._initCollection(name, CollectionID(collectionID)), nil
}

func (bucket *Bucket) _initCollection(name sgbucket.DataStoreNameImpl, id CollectionID) *Collection {
	collection := newCollection(bucket, name, id)
	bucket.collections[name] = collection
	return collection
}

func (bucket *Bucket) getCollection(name sgbucket.DataStoreNameImpl) (*Collection, error) {
	return bucket.getOrCreateCollection(name, false)
}

// getOrCreateCollection returns a MissingError if the collection doesn't exist and orCreate is false.
func (bucket *Bucket) getOrCreateCollection(name sgbucket.DataStoreNameImpl, orCreate bool) (*Collection, error) {
	bucket.mutex.Lock()
	defer bucket.mutex.Unlock()

	cached, isCached := bucket.collections[name]
	if isCached && bucket._closed {
		return cached, nil
	}

	id, err := bucket._getCollectionID(name.Scope, name.Collection)
	if err == nil {
		// Ids are never reused, so a cached handle with a different id was dropped by another copy.
		if isCached {
			if cached.id == id {
				return cached, nil
			}
			bucket._stopFeeds(cached.id, ErrCollectionDropped)
		}
		return bucket._initCollection(name, id), nil
	} else if errors.Is(err, sql.ErrNoRows) {
		if isCached {
			bucket._stopFeeds(cached.id, ErrCollectionDropped)
			delete(bucket.collections, name)
		}
		if orCreate {
			return bucket._createCollection(name)
		} else {
			return nil, sgbucket.MissingError{Key: name.String()}
		}
	} else {
		return nil, err
	}
}

/*  unused (so far)
func (bucket *Bucket) getCollectionByID(id CollectionID) (*Collection, error) {

	bucket.mutex.Lock()
	defer bucket.mutex.Unlock()

	for _, coll := range bucket.collections {
		if coll.id == id {
			return coll, nil
		}
	}
	row := bucket.db().QueryRow(`SELECT scope,name FROM collections WHERE id=?1`, id)
	var scope, name string
	err := scan(row, &scope, &name)
	if err != nil {
		return nil, err
	}
	dsName := sgbucket.DataStoreNameImpl{Scope: scope, Collection: name}
	return bucket._initCollection(dsName, id), nil
}
*/

func (bucket *Bucket) dropCollection(name sgbucket.DataStoreNameImpl) error {
	bucket.mutex.Lock()
	defer bucket.mutex.Unlock()

	// Other copies may have feeds on this collection without having it cached here.
	id, err := bucket._getCollectionID(name.ScopeName(), name.CollectionName())
	if err == nil {
		bucket._stopFeeds(id, ErrCollectionDropped)
	} else if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	delete(bucket.collections, name)

	_, err = bucket._db().Exec(`DELETE FROM collections WHERE scope=? AND name=?`, name.ScopeName(), name.CollectionName())
	if err != nil {
		return err
	}
	return nil
}

//////// EXPIRATION (CUSTOM API):

// nextExpiration returns the earliest expiration time of any document, or 0 if none.
func (bucket *Bucket) nextExpiration() (exp Exp, err error) {
	var expVal sql.NullInt64
	row := bucket.db().QueryRow(`SELECT min(exp) FROM documents WHERE tombstone = 0 AND exp > 0`)
	err = scan(row, &expVal)
	if expVal.Valid {
		exp = Exp(expVal.Int64)
	}
	return
}

// expireDocuments immediately deletes all expired documents in this bucket.
func (bucket *Bucket) expireDocuments(ctx context.Context) (int64, error) {
	names, err := bucket.ListDataStores(ctx)
	if err != nil {
		return 0, err
	}
	var count int64
	for _, name := range names {
		coll, err := bucket.getCollection(name.(sgbucket.DataStoreNameImpl))
		if _, ok := errors.AsType[sgbucket.MissingError](err); ok {
			continue // dropped since it was listed
		} else if err != nil {
			return 0, err
		}
		n, err := coll.expireDocuments(ctx)
		if err != nil {
			return 0, err
		}
		count += n
	}
	return count, nil
}

// scheduleExpiration schedules the next expiration of documents to occur, from the minimum expiration value in the bucket.
func (bucket *Bucket) scheduleExpiration() {
	if nextExp, err := bucket.nextExpiration(); err == nil {
		bucket.expManager.scheduleExpirationAtOrBefore(nextExp)
	}
}

func (bucket *Bucket) doExpiration(ctx context.Context) {
	bucket.expManager.clearNext()

	debug("EXP: Running scheduled expiration...")
	if n, err := bucket.expireDocuments(ctx); err != nil {
		// If there's an error expiring docs, it means there is a programming error of a leaked expiration goroutine.
		panic("Error expiring docs: " + err.Error())
	} else if n > 0 {
		info("Bucket %s expired %d docs", bucket, n)
	}

	bucket.scheduleExpiration()
}

// Completely removes all deleted documents (tombstones).
func (bucket *Bucket) PurgeTombstones() (count int64, err error) {
	traceEnter("PurgeTombstones", "")
	err = bucket.inTransaction(func(txn *sql.Tx) error {
		result, err := txn.Exec(`DELETE FROM documents WHERE value IS NULL`)
		if err == nil {
			count, err = result.RowsAffected()
		}
		return err
	})
	traceExit("PurgeTombstones", err, "%d", count)
	return
}

var (
	// Enforce interface conformance:
	_ sgbucket.BucketStore            = &Bucket{}
	_ sgbucket.DynamicDataStoreBucket = &Bucket{}
	_ sgbucket.DeleteableStore        = &Bucket{}
	_ sgbucket.MutationFeedStore      = &Bucket{}
)
