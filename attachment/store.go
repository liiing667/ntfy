package attachment

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"heckel.io/ntfy/v2/log"
	"heckel.io/ntfy/v2/model"
	"heckel.io/ntfy/v2/s3"
	"heckel.io/ntfy/v2/util"
)

const (
	tagStore            = "attachment_store"
	syncInterval        = 15 * time.Minute // How often to run the background sync loop
	defaultCloseTimeout = 30 * time.Second // Bounded wait for the sync loop during shutdown
)

var (
	errInvalidFileID     = errors.New("invalid file ID")
	errInvalidBackendKey = errors.New("invalid backend key")
)

// Store manages attachment storage with shared logic for size tracking, limiting,
// ID validation, recoverable transfers and background sync to reconcile storage
// with the database.
//
// Logical file IDs (message IDs) are mapped to content-derived physical
// resources through a persisted index. Space is therefore counted once per
// physical resource even when several file IDs reference identical bytes, and
// re-writing the same file ID never double-counts. Every write is driven by a
// persisted, reviewable transfer Plan that can be resumed or rolled back after a
// crash without ever corrupting the previously committed artifact.
type Store struct {
	backend              backend
	kind                 string                           // "file" or "s3"
	limit                int64                            // Defined limit of the store in bytes
	size                 int64                            // Current size of the store in bytes (unique resources)
	index                *storeIndex                      // Persisted file ID -> resource mapping
	plans                map[string]*Plan                 // In-flight and recent transfer plans
	attachmentsWithSizes func() (map[string]int64, error) // Returns file ID -> size for active attachments
	orphanGracePeriod    time.Duration                    // Don't delete orphaned objects younger than this
	closeTimeout         time.Duration                    // Maximum time Close() waits for the sync loop
	closeChan            chan struct{}
	doneChan             chan struct{}
	closed               bool         // True once Close has been invoked (idempotent Close)
	mu                   sync.RWMutex // Protects size, index and plans
}

// NewFileStore creates a new file-system backed attachment cache
func NewFileStore(dir string, totalSizeLimit int64, orphanGracePeriod time.Duration, attachmentsWithSizes func() (map[string]int64, error)) (*Store, error) {
	b, err := newFileBackend(dir)
	if err != nil {
		return nil, err
	}
	return newStore(b, "file", totalSizeLimit, orphanGracePeriod, attachmentsWithSizes)
}

// NewS3Store creates a new S3-backed attachment cache. The s3URL must be in the format:
//
//	s3://ACCESS_KEY:SECRET_KEY@BUCKET[/PREFIX]?region=REGION[&endpoint=ENDPOINT][&disable_http2=true]
func NewS3Store(s3URL string, totalSizeLimit int64, orphanGracePeriod time.Duration, attachmentsWithSizes func() (map[string]int64, error)) (*Store, error) {
	config, err := s3.ParseURL(s3URL)
	if err != nil {
		return nil, err
	}
	return newStore(newS3Backend(s3.New(config)), "s3", totalSizeLimit, orphanGracePeriod, attachmentsWithSizes)
}

func newStore(backend backend, kind string, totalSizeLimit int64, orphanGracePeriod time.Duration, attachmentsWithSizes func() (map[string]int64, error)) (*Store, error) {
	c := &Store{
		backend:              backend,
		kind:                 kind,
		limit:                totalSizeLimit,
		index:                newStoreIndex(),
		plans:                make(map[string]*Plan),
		attachmentsWithSizes: attachmentsWithSizes,
		orphanGracePeriod:    orphanGracePeriod,
		closeTimeout:         defaultCloseTimeout,
		closeChan:            make(chan struct{}),
		doneChan:             make(chan struct{}),
	}
	if err := c.bootstrap(); err != nil {
		return nil, fmt.Errorf("attachment store: bootstrap failed: %w", err)
	}
	if attachmentsWithSizes != nil {
		go c.syncLoop()
	} else {
		close(c.doneChan)
	}
	return c, nil
}

// --- Backend key layout -----------------------------------------------------
//
// The physical identity of an upload is its content-derived resource key
// (sha256-<hash>). How that resource is materialized depends on the backend:
//
//   - file backend: committed attachments live at the cache root under their
//     bare file ID (legacy layout). Identical content is hard-linked to one
//     canonical object under .ntfy-resources/, so duplicate bytes occupy one
//     inode and one block of disk space.
//   - s3 backend: every physical resource lives once under resources/<key>;
//     logical file IDs only exist as index entries.
//
// Staging objects and transfer plans use random keys, so concurrent or
// interrupted transfers never overwrite each other's data.

func (c *Store) stagingKey(planID string) string {
	if c.kind == "s3" {
		return s3StagingPrefix + planID
	}
	return path.Join(fileStagingDir, planID)
}

func (c *Store) planKey(planID string) string {
	if c.kind == "s3" {
		return s3PlansPrefix + planID + ".json"
	}
	return path.Join(filePlansDir, planID+".json")
}

func (c *Store) indexKeyName() string {
	if c.kind == "s3" {
		return s3IndexKey
	}
	return fileIndexName
}

// committedKey maps a logical file ID to the key used to read its bytes.
func (c *Store) committedKey(fileID string) string {
	if c.kind == "s3" {
		return s3ResourcePrefix + c.index.Files[fileID]
	}
	return fileID
}

// canonicalKey maps a physical resource key to the backend object holding its
// bytes. On S3 that object is the only copy; on the file backend it is the
// hard-link source under .ntfy-resources/.
func (c *Store) canonicalKey(resourceKey string) string {
	if c.kind == "s3" {
		return s3ResourcePrefix + resourceKey
	}
	return path.Join(fileResourceDir, resourceKey)
}

func isPlanKey(kind, key string) bool {
	if kind == "s3" {
		return strings.HasPrefix(key, s3PlansPrefix)
	}
	return strings.HasPrefix(key, filePlansDir+"/")
}

func isStagingKey(kind, key string) bool {
	if kind == "s3" {
		return strings.HasPrefix(key, s3StagingPrefix)
	}
	return strings.HasPrefix(key, fileStagingDir+"/")
}

func isResourceMetaKey(kind, key string) bool {
	if kind == "s3" {
		return strings.HasPrefix(key, s3ResourcePrefix)
	}
	return strings.HasPrefix(key, fileResourceDir+"/")
}

func isIndexKey(kind, key string) bool {
	if kind == "s3" {
		return key == s3IndexKey
	}
	return key == fileIndexName
}

// contentResourceKey derives the physical resource identity from the payload.
// The file ID is deliberately not part of it: identical content is the same
// resource regardless of which logical attachment name it was uploaded under.
func contentResourceKey(hash string) string {
	return "sha256-" + hash
}

// --- Persistence ------------------------------------------------------------

// saveIndex atomically persists the file ID -> resource mapping. The index is
// the single source of truth used on restart to rebuild quota.
func (c *Store) saveIndex() error {
	data, err := json.MarshalIndent(c.index, "", "  ")
	if err != nil {
		return err
	}
	return c.backend.Put(c.indexKeyName(), strings.NewReader(string(data)), int64(len(data)))
}

// loadIndex reads the persisted index, returning an empty index when none exists
// yet (fresh store).
func (c *Store) loadIndex() (*storeIndex, error) {
	reader, _, err := c.backend.Get(c.indexKeyName())
	if err != nil {
		// A missing index means either a fresh store or a legacy deployment that
		// stored objects directly under their file ID. Both cases are repaired by
		// reconcileWithBackend, so start from an empty index.
		return newStoreIndex(), nil
	}
	defer reader.Close()
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, err
	}
	idx := newStoreIndex()
	if err := json.Unmarshal(data, idx); err != nil {
		return nil, fmt.Errorf("parsing persisted index: %w", err)
	}
	if idx.Files == nil {
		idx.Files = make(map[string]string)
	}
	if idx.Resources == nil {
		idx.Resources = make(map[string]int64)
	}
	return idx, nil
}

func (c *Store) savePlan(p *Plan) error {
	p.UpdatedAt = time.Now()
	data, err := json.MarshalIndent(p, "", "  ")
	if err != nil {
		return err
	}
	return c.backend.Put(c.planKey(p.ID), strings.NewReader(string(data)), int64(len(data)))
}

func (c *Store) deletePlan(p *Plan) {
	delete(c.plans, p.ID)
	if err := c.backend.Delete(c.planKey(p.ID)); err != nil {
		log.Tag(tagStore).Field("plan_id", p.ID).Err(err).Warn("Failed to delete transfer plan")
	}
}

// bootstrap loads the persisted index and transfer plans, recovers or rolls
// back every interrupted transfer, and reconciles the in-memory state with the
// backend so that Size()/Remaining() are correct immediately after a restart.
func (c *Store) bootstrap() error {
	idx, err := c.loadIndex()
	if err != nil {
		return err
	}
	c.index = idx
	if err := c.loadPlans(); err != nil {
		return err
	}
	if err := c.recoverPlans(); err != nil {
		return err
	}
	var active map[string]int64
	if c.attachmentsWithSizes != nil {
		active, err = c.attachmentsWithSizes()
		if err != nil {
			return fmt.Errorf("attachment store: failed to load existing attachments: %w", err)
		}
	}
	if err := c.reconcileWithBackend(active, time.Now().Add(-c.orphanGracePeriod)); err != nil {
		return err
	}
	c.mu.Lock()
	c.size = c.index.totalSize()
	c.mu.Unlock()
	return nil
}

// loadPlans reads every persisted transfer plan document.
func (c *Store) loadPlans() error {
	objects, err := c.backend.List()
	if err != nil {
		return err
	}
	for _, obj := range objects {
		if !isPlanKey(c.kind, obj.ID) {
			continue
		}
		reader, _, err := c.backend.Get(obj.ID)
		if err != nil {
			return err
		}
		data, err := io.ReadAll(reader)
		reader.Close()
		if err != nil {
			return err
		}
		p := &Plan{}
		if err := json.Unmarshal(data, p); err != nil {
			log.Tag(tagStore).Field("key", obj.ID).Err(err).Warn("Ignoring unreadable transfer plan")
			continue
		}
		c.plans[p.ID] = p
	}
	return nil
}

// recoverPlans finishes or rolls back transfers that were in flight when the
// process exited. Committed artifacts are never modified here.
func (c *Store) recoverPlans() error {
	for _, p := range c.plans {
		switch p.State {
		case planStateUploading:
			// The staging upload cannot be complete: discard it and keep the
			// previously committed resource for the file ID untouched.
			p.State = planStateFailed
			p.Error = "interrupted during upload"
			c.rollbackPlan(p)
		case planStateCommitting:
			if err := c.resumeCommit(p); err != nil {
				return err
			}
		case planStateFailed:
			c.rollbackPlan(p)
		case planStateCompleted:
			c.deletePlan(p)
		}
	}
	return nil
}

// rollbackPlan removes the staging object and persisted plan of a failed
// transfer. The index is not touched, so the old artifact stays intact.
func (c *Store) rollbackPlan(p *Plan) {
	if err := c.backend.Delete(p.StagingKey); err != nil {
		log.Tag(tagStore).Field("plan_id", p.ID).Err(err).Warn("Failed to delete staging object")
	}
	if err := c.savePlan(p); err != nil {
		log.Tag(tagStore).Field("plan_id", p.ID).Err(err).Warn("Failed to persist failed plan")
	}
	// The failed plan document is intentionally retained (in memory and in the
	// backend) so interrupted transfers stay reviewable. Its staging bytes have
	// already been removed, so it costs no attachment quota.
}

// resumeCommit completes an interrupted committing plan idempotently. Re-running
// every step is safe: promoting an existing object is a no-op overwrite, and the
// index switch only replaces the same mapping.
func (c *Store) resumeCommit(p *Plan) error {
	if p.ResourceKey == "" {
		p.State = planStateFailed
		p.Error = "interrupted before resource key was known"
		c.rollbackPlan(p)
		return nil
	}
	exists, err := c.backend.Exists(p.StagingKey)
	if err != nil {
		return err
	}
	if !exists {
		p.State = planStateFailed
		p.Error = "staging object missing after restart"
		c.rollbackPlan(p)
		return nil
	}
	if err := c.promoteAndSwitch(p); err != nil {
		return err
	}
	p.State = planStateCompleted
	if err := c.savePlan(p); err != nil {
		return err
	}
	c.deletePlan(p)
	return nil
}

// reconcileWithBackend rebuilds the index from what is actually present in the
// backend. It handles three situations:
//
//  1. Legacy file-backend deployments where every attachment was stored directly
//     under its bare file ID with no index.
//  2. Index entries whose canonical object vanished (e.g. manual deletion).
//  3. Canonical resource objects or staging leftovers with no index reference.
//
// active is the database's set of currently active file IDs (nil when the
// database is unavailable, e.g. unit tests with no cache). Unknown root-level
// objects are only adopted when the database still considers their file ID
// active, so an expired attachment whose mapping was just removed cannot be
// silently resurrected.
func (c *Store) reconcileWithBackend(active map[string]int64, cutoff ...time.Time) error {
	objects, err := c.backend.List()
	if err != nil {
		return err
	}
	backendIDs := make(map[string]object, len(objects))
	for _, obj := range objects {
		backendIDs[obj.ID] = obj
	}
	if c.kind == "file" {
		var grace time.Time
		if len(cutoff) > 0 {
			grace = cutoff[0]
		}
		if err := c.reconcileFileBackend(backendIDs, active, grace); err != nil {
			return err
		}
	} else {
		if err := c.reconcileS3Backend(backendIDs); err != nil {
			return err
		}
	}
	return c.saveIndex()
}

// reconcileFileBackend repairs the on-disk layout. Root-level objects named with
// a valid message ID are committed attachments: unknown ones are adopted into the
// index (legacy upgrade), and every adopted/known resource gets a canonical
// hard-linked object in .ntfy-resources so dedup accounting works.
func (c *Store) reconcileFileBackend(backendIDs map[string]object, active map[string]int64, grace time.Time) error {
	for key, obj := range backendIDs {
		if !model.ValidMessageID(key) {
			continue // meta objects, staging and plans are handled elsewhere
		}
		resourceKey, known := c.index.Files[key]
		if !known {
			// Do not resurrect objects the database has already expired. Without
			// a database (active == nil) every root object is treated as active
			// for backwards compatibility with standalone store tests.
			if active != nil {
				if _, ok := active[key]; !ok {
					// A fresh object the database does not know yet is almost
					// certainly an in-flight upload whose message row is still
					// batched in memory. Leave it alone until it ages past the
					// orphan grace period; the next sync adopts or reaps it.
					if !grace.IsZero() && obj.LastModified.After(grace) {
						continue
					}
					continue
				}
			}
			// Legacy object with no index entry. Its content defines its identity.
			hash, err := c.hashObject(key)
			if err != nil {
				return err
			}
			resourceKey = contentResourceKey(hash)
			c.index.Files[key] = resourceKey
		}
		canonical := c.canonicalKey(resourceKey)
		if _, exists := c.index.Resources[resourceKey]; !exists {
			c.index.Resources[resourceKey] = obj.Size
		}
		if _, ok := backendIDs[canonical]; !ok {
			if err := c.backend.Link(key, canonical); err != nil {
				return err
			}
		}
	}
	// Drop index entries whose committed file disappeared, and garbage collect
	// canonical objects without any referencing file ID.
	c.gcIndex(backendIDs)
	return nil
}

// reconcileS3Backend repairs the namespaced S3 layout.
func (c *Store) reconcileS3Backend(backendIDs map[string]object) error {
	// Adopt resource objects unknown to the index (they carry their identity in
	// the key name, so no hashing is needed).
	for key, obj := range backendIDs {
		if !isResourceMetaKey(c.kind, key) {
			continue
		}
		resourceKey := strings.TrimPrefix(key, s3ResourcePrefix)
		if _, ok := c.index.Resources[resourceKey]; !ok {
			c.index.Resources[resourceKey] = obj.Size
		}
	}
	// Adopt legacy objects stored directly under their bare file ID. They are
	// copied into the namespaced resource area and referenced from the index; the
	// original object is reaped once nothing references it.
	for key, obj := range backendIDs {
		if !model.ValidMessageID(key) {
			continue
		}
		if _, known := c.index.Files[key]; known {
			continue
		}
		resourceKey := "legacy-" + key
		canonical := c.canonicalKey(resourceKey)
		if _, exists := backendIDs[canonical]; !exists {
			if err := c.backend.Copy(key, canonical); err != nil {
				return err
			}
		}
		c.index.Files[key] = resourceKey
		c.index.Resources[resourceKey] = obj.Size
	}
	c.gcIndex(backendIDs)
	return nil
}

// gcIndex removes dangling index entries and deletes canonical resources that no
// file ID references anymore. It never touches objects that are still referenced,
// so removing an old version cannot delete a new version sharing its bytes.
func (c *Store) gcIndex(backendIDs map[string]object) {
	referenced := make(map[string]int64)
	for fileID, resourceKey := range c.index.Files {
		committed := c.committedKey(fileID)
		obj, exists := backendIDs[committed]
		if !exists {
			log.Tag(tagStore).Field("message_id", fileID).Warn("Attachment index entry has no backing object; dropping it")
			delete(c.index.Files, fileID)
			continue
		}
		referenced[resourceKey] = obj.Size
	}
	for resourceKey, size := range referenced {
		c.index.Resources[resourceKey] = size
	}
	for resourceKey := range c.index.Resources {
		if _, ok := referenced[resourceKey]; ok {
			continue
		}
		canonical := c.canonicalKey(resourceKey)
		if err := c.backend.Delete(canonical); err != nil {
			log.Tag(tagStore).Field("resource", resourceKey).Err(err).Warn("Failed to delete unreferenced resource")
			continue
		}
		delete(c.index.Resources, resourceKey)
	}
}

// hashObject computes the SHA-256 of a backend object's contents.
func (c *Store) hashObject(key string) (string, error) {
	reader, _, err := c.backend.Get(key)
	if err != nil {
		return "", err
	}
	defer reader.Close()
	h := sha256.New()
	if _, err := io.Copy(h, reader); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// Write stores an attachment file under the given file ID. If the ID already
// exists, the upload is a recoverable replacement: bytes stream into a unique
// staging object and the previously committed artifact stays readable until the
// new resource is fully persisted and the index switches atomically.
//
// The untrustedLength is a hint from the client's Content-Length header.
func (c *Store) Write(id string, reader io.Reader, untrustedLength int64, limiters ...util.Limiter) (int64, error) {
	if !model.ValidMessageID(id) {
		return 0, errInvalidFileID
	}
	log.Tag(tagStore).Field("message_id", id).Debug("Writing attachment")
	plan := &Plan{
		ID:         util.RandomString(20),
		FileID:     id,
		State:      planStateUploading,
		StagingKey: c.stagingKey(util.RandomString(20)),
		CreatedAt:  time.Now(),
	}
	c.mu.Lock()
	c.plans[plan.ID] = plan
	c.mu.Unlock()
	if err := c.savePlan(plan); err != nil {
		return 0, err
	}

	limiters = append(limiters, util.NewFixedLimiter(c.Remaining()))
	countingReader := util.NewCountingReader(reader)
	hashingReader := newHashingReadCloser(countingReader)
	limitReader := util.NewLimitReader(hashingReader, limiters...)

	putErr := c.backend.Put(plan.StagingKey, limitReader, untrustedLength)
	size := countingReader.Total()
	if putErr != nil {
		plan.Size = size
		plan.Error = putErr.Error()
		plan.State = planStateFailed
		// Best-effort persistence of the failed state before cleanup; the staging
		// object removal itself is the authoritative rollback.
		_ = c.savePlan(plan)
		c.rollbackPlan(plan)
		return 0, putErr
	}

	// The upload is fully on disk/object storage. From here on a crash leaves a
	// resumable committing plan instead of a partial object.
	plan.Size = size
	plan.ResourceKey = contentResourceKey(hex.EncodeToString(hashingReader.Sum(nil)))
	plan.State = planStateCommitting
	if err := c.savePlan(plan); err != nil {
		return 0, err
	}
	if err := c.promoteAndSwitch(plan); err != nil {
		plan.State = planStateFailed
		plan.Error = err.Error()
		_ = c.savePlan(plan)
		c.rollbackPlan(plan)
		return 0, err
	}
	plan.State = planStateCompleted
	if err := c.savePlan(plan); err != nil {
		return 0, err
	}
	c.deletePlan(plan)
	return size, nil
}

// promoteAndSwitch turns the staging object into a committed physical resource
// and atomically updates the index, releasing any old resource that the file ID
// previously pointed at once its reference count reaches zero.
func (c *Store) promoteAndSwitch(plan *Plan) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	canonical := c.canonicalKey(plan.ResourceKey)
	resourceExists := false
	if _, ok := c.index.Resources[plan.ResourceKey]; ok {
		resourceExists = true
	} else if exists, err := c.backend.Exists(canonical); err != nil {
		return err
	} else if exists {
		resourceExists = true
	}

	var oldKey string
	if old, ok := c.index.Files[plan.FileID]; ok && old != plan.ResourceKey {
		oldKey = old
	}

	if !resourceExists {
		if c.kind == "file" {
			// Promote the staging object into the canonical resource location.
			if err := c.backend.Copy(plan.StagingKey, canonical); err != nil {
				return err
			}
		} else {
			if err := c.backend.Copy(plan.StagingKey, canonical); err != nil {
				return err
			}
		}
		c.index.Resources[plan.ResourceKey] = plan.Size
	}

	// Switch the logical mapping. The old canonical bytes are reclaimed only when
	// no other file ID references them, so removing an old version can never
	// delete a new version that happens to share identical content.
	c.index.Files[plan.FileID] = plan.ResourceKey
	// On the file backend the committed attachment lives at the cache root under
	// the bare file ID. Only swap the root entry once the new canonical object is
	// fully in place, so an error here can never leave the logical file without a
	// backing object. The old root file is unlinked but its canonical bytes
	// survive until the reference-count check below.
	if c.kind == "file" {
		if err := c.backend.Delete(plan.FileID); err != nil {
			return err
		}
		if err := c.backend.Link(canonical, plan.FileID); err != nil {
			return err
		}
	}
	if oldKey != "" && c.index.referenceCount(oldKey) == 0 {
		if err := c.backend.Delete(c.canonicalKey(oldKey)); err != nil {
			return err
		}
		delete(c.index.Resources, oldKey)
	}

	// The staging object has served its purpose.
	if err := c.backend.Delete(plan.StagingKey); err != nil {
		return err
	}
	c.size = c.index.totalSize()
	return c.saveIndex()
}

// Read retrieves an attachment file by its logical file ID.
func (c *Store) Read(id string) (io.ReadCloser, int64, error) {
	if !model.ValidMessageID(id) {
		return nil, 0, errInvalidFileID
	}
	c.mu.RLock()
	_, ok := c.index.Files[id]
	c.mu.RUnlock()
	if !ok {
		return nil, 0, fmt.Errorf("%w: %s", os.ErrNotExist, id)
	}
	return c.backend.Get(c.committedKey(id))
}

// Remove deletes attachment files by logical ID. A physical resource is only
// deleted when the removed file ID was its last reference: if another file ID
// (including a newer replacement sharing identical bytes) still points at it,
// its bytes are retained and only the mapping is dropped.
func (c *Store) Remove(ids ...string) error {
	for _, id := range ids {
		if !model.ValidMessageID(id) {
			return errInvalidFileID
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, id := range ids {
		log.Tag(tagStore).Field("message_id", id).Debug("Removing attachment")
		resourceKey, ok := c.index.Files[id]
		if !ok {
			// Defensive cleanup for legacy objects that were never indexed.
			if err := c.backend.Delete(id); err != nil {
				return err
			}
			continue
		}
		delete(c.index.Files, id)
		if c.kind == "file" {
			if err := c.backend.Delete(id); err != nil {
				return err
			}
		}
		if c.index.referenceCount(resourceKey) == 0 {
			if err := c.backend.Delete(c.canonicalKey(resourceKey)); err != nil {
				return err
			}
			delete(c.index.Resources, resourceKey)
		}
	}
	c.size = c.index.totalSize()
	return c.saveIndex()
}

// Plans returns a snapshot of all currently observable transfer plans. It is the
// reviewable view of in-flight and recently failed transfers, including their
// staging key, target resource key, byte count and state.
func (c *Store) Plans() []*Plan {
	c.mu.RLock()
	defer c.mu.RUnlock()
	plans := make([]*Plan, 0, len(c.plans))
	for _, p := range c.plans {
		cp := *p
		plans = append(plans, &cp)
	}
	return plans
}

// Plan returns the transfer plan with the given plan ID, or nil if no such plan
// exists (completed plans are removed once their audit window is over).
func (c *Store) Plan(planID string) *Plan {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if p, ok := c.plans[planID]; ok {
		cp := *p
		return &cp
	}
	return nil
}

// ResourceSize reports the bytes physically occupied by the resource backing the
// given file ID. It is the real-resource view used to verify quota accounting.
func (c *Store) ResourceSize(id string) (int64, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	resourceKey, ok := c.index.Files[id]
	if !ok {
		return 0, false
	}
	size, ok := c.index.Resources[resourceKey]
	return size, ok
}

// Sync triggers an immediate reconciliation of storage with the database.
func (c *Store) Sync() error {
	return c.sync()
}

// sync reconciles the backend storage with the database. The database query only
// returns active attachments (not expired, not marked deleted), which makes this
// the single place where expiry, message-history state and physical cleanup
// converge:
//
//   - file IDs missing from the active set have their mappings removed; their
//     physical resources are deleted only when no other file ID references them;
//   - unknown objects older than the orphan grace period are reaped, while
//     recently written staging objects are protected from upload races;
//   - the total size is recomputed from physical resources afterwards, so quota
//     always matches the bytes actually present in the backend.
func (c *Store) sync() error {
	if c.attachmentsWithSizes == nil {
		return nil
	}
	active, err := c.attachmentsWithSizes()
	if err != nil {
		return fmt.Errorf("attachment sync: failed to get existing attachments: %w", err)
	}
	remoteObjects, err := c.backend.List()
	if err != nil {
		return fmt.Errorf("attachment sync: failed to list objects: %w", err)
	}
	cutoff := time.Now().Add(-c.orphanGracePeriod)
	c.mu.Lock()
	defer c.mu.Unlock()

	if err := c.dropInactiveMappings(active); err != nil {
		return err
	}
	if err := c.reapOrphans(remoteObjects, cutoff); err != nil {
		return err
	}
	// Adopt legacy root-level objects and repair missing canonical objects. The
	// lock is re-entrant for this goroutine's purposes: reconcileWithBackend only
	// touches c.index and the backend, both already owned here.
	if err := c.reconcileWithBackend(active, cutoff); err != nil {
		return err
	}
	c.size = c.index.totalSize()

	// Clean up incomplete multipart uploads (S3 only).
	if err := c.backend.DeleteIncomplete(cutoff); err != nil {
		log.Tag(tagStore).Err(err).Warn("Failed to abort incomplete uploads from attachment cache")
	}
	log.Tag(tagStore).Debug("Attachment store updated: %d attachment(s), %s", len(c.index.Files), util.FormatSizeHuman(c.size))
	return nil
}

// dropInactiveMappings removes file IDs that the database no longer considers
// active (expired or marked deleted) and reclaims every physical resource that
// loses its last reference in the process.
func (c *Store) dropInactiveMappings(active map[string]int64) error {
	var obsoleteResourceKeys []string
	for fileID, resourceKey := range c.index.Files {
		if _, ok := active[fileID]; ok {
			continue
		}
		delete(c.index.Files, fileID)
		if c.kind == "file" {
			if err := c.backend.Delete(fileID); err != nil {
				return err
			}
		}
		if c.index.referenceCount(resourceKey) == 0 {
			obsoleteResourceKeys = append(obsoleteResourceKeys, resourceKey)
			delete(c.index.Resources, resourceKey)
		}
	}
	for _, resourceKey := range obsoleteResourceKeys {
		if err := c.backend.Delete(c.canonicalKey(resourceKey)); err != nil {
			return fmt.Errorf("attachment sync: failed to delete obsolete resource: %w", err)
		}
	}
	return c.saveIndex()
}

// reapOrphans deletes backend objects that no plan or index references. Recent
// staging objects and plan documents are protected by the grace period because
// an upload may legitimately be in flight.
func (c *Store) reapOrphans(remoteObjects []object, cutoff time.Time) error {
	knownKeys := c.knownBackendKeys()
	var orphanKeys []string
	for _, obj := range remoteObjects {
		if _, ok := knownKeys[obj.ID]; ok {
			continue
		}
		if isStagingKey(c.kind, obj.ID) || isPlanKey(c.kind, obj.ID) {
			if obj.LastModified.After(cutoff) {
				continue
			}
		} else if model.ValidMessageID(obj.ID) {
			// Bare file-ID objects are committed attachments (all backends use
			// this layout; S3 additionally supports the namespaced one). An
			// unknown one is either a legacy object or an attachment whose
			// message row is still batched in memory; protect recent objects so
			// an in-flight publish is never reaped.
			if obj.LastModified.After(cutoff) {
				continue
			}
			continue
		} else if isIndexKey(c.kind, obj.ID) {
			continue
		}
		orphanKeys = append(orphanKeys, obj.ID)
	}
	if len(orphanKeys) > 0 {
		log.Tag(tagStore).Debug("Deleting %d orphaned attachment object(s)", len(orphanKeys))
		if err := c.backend.Delete(orphanKeys...); err != nil {
			return fmt.Errorf("attachment sync: failed to delete orphaned objects: %w", err)
		}
	}
	return nil
}

// knownBackendKeys returns the set of backend keys that the current index,
// plans and meta objects legitimately occupy.
func (c *Store) knownBackendKeys() map[string]struct{} {
	known := make(map[string]struct{})
	known[c.indexKeyName()] = struct{}{}
	for fileID, resourceKey := range c.index.Files {
		if c.kind == "file" {
			known[fileID] = struct{}{}
		} else {
			known[s3ResourcePrefix+resourceKey] = struct{}{}
		}
		known[c.canonicalKey(resourceKey)] = struct{}{}
	}
	for _, p := range c.plans {
		known[c.planKey(p.ID)] = struct{}{}
		known[p.StagingKey] = struct{}{}
	}
	return known
}

// Size returns the current total size of all physical resources. Identical
// content referenced by multiple file IDs is counted only once.
func (c *Store) Size() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.size
}

// Remaining returns the remaining capacity for attachments
func (c *Store) Remaining() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	remaining := c.limit - c.size
	if remaining < 0 {
		return 0
	}
	return remaining
}

// Close stops the background sync goroutine. The wait is bounded: a sync call
// can legitimately park on a wedged database or object store, and shutdown must
// give up rather than block forever while systemd waits to SIGKILL the process.
// A timed-out Close leaves the sync goroutine behind, but all writes are already
// persisted through the index and plans, so the next startup recovers cleanly.
func (c *Store) Close() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	c.mu.Unlock()
	close(c.closeChan)
	select {
	case <-c.doneChan:
	case <-time.After(c.closeTimeout):
		log.Tag(tagStore).Warn("Attachment store did not stop within %s; continuing shutdown", c.closeTimeout)
	}
}

// SetCloseTimeout overrides the bounded shutdown wait. It exists for tests that
// need to exercise the wedged-store shutdown path without waiting the full
// default timeout.
func (c *Store) SetCloseTimeout(d time.Duration) {
	c.closeTimeout = d
}

func (c *Store) syncLoop() {
	defer close(c.doneChan)
	// The first reconciliation is delayed by the orphan grace period on purpose.
	// At startup the database may not yet have visible rows for attachments that
	// were just published (batched writes) or were in flight during a restart, and
	// deleting "unknown" objects immediately would race those uploads. Quota is
	// already hydrated from the database in newStore, so nothing depends on an
	// immediate sync for correctness.
	graceTimer := time.NewTimer(c.orphanGracePeriod)
	defer graceTimer.Stop()
	ticker := time.NewTicker(syncInterval)
	defer ticker.Stop()
	for {
		select {
		case <-graceTimer.C:
			if err := c.sync(); err != nil {
				log.Tag(tagStore).Err(err).Warn("Attachment sync failed")
			}
		case <-ticker.C:
			if err := c.sync(); err != nil {
				log.Tag(tagStore).Err(err).Warn("Attachment sync failed")
			}
		case <-c.closeChan:
			return
		}
	}
}
