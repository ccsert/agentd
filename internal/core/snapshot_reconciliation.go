package core

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const snapshotPrefix = "snapshots/"
const snapshotScanLimit = 1000

type snapshotLocation struct {
	driver string
	value  string
}

// scanOrphanSnapshots requires snapshotMu so an object cannot be classified
// between Put and its SQLite commit. The SPI lists by prefix without paging;
// bound the reconciliation work performed on the returned objects.
func (s *snapshotManager) scanOrphanSnapshots(ctx context.Context, warnings *[]string, visit func(spi.ArtifactStore, spi.ArtifactRef) bool) error {
	if s.stores == nil {
		return nil
	}
	recs, err := s.inventory.ListWorkspaceSnapshots(ctx, "", snapshotScanLimit)
	if err != nil {
		return err
	}
	keys := make(map[snapshotLocation]struct{}, len(recs))
	uris := make(map[snapshotLocation]struct{}, len(recs))
	for _, rec := range recs {
		keys[snapshotLocation{rec.StorageDriver, rec.ArtifactKey}] = struct{}{}
		uris[snapshotLocation{rec.StorageDriver, rec.ArtifactURI}] = struct{}{}
	}
	indexTruncated := len(recs) == snapshotScanLimit
	for _, name := range s.stores.Names() {
		store, err := s.stores.Resolve(name)
		if err != nil {
			return err
		}
		refs, err := store.List(ctx, snapshotPrefix)
		if err != nil {
			*warnings = append(*warnings, "could not list snapshot blobs for "+name)
			continue
		}
		checked := 0
		for _, ref := range refs {
			if err := ctx.Err(); err != nil {
				return err
			}
			if !strings.HasPrefix(ref.Key, snapshotPrefix) || ref.Key == snapshotPrefix {
				continue
			}
			_, knownKey := keys[snapshotLocation{name, ref.Key}]
			_, knownURI := uris[snapshotLocation{name, ref.URI}]
			if knownKey || ref.URI != "" && knownURI {
				continue
			}
			if checked == snapshotScanLimit {
				*warnings = append(*warnings, "snapshot blob scan reached the batch limit for "+name)
				break
			}
			checked++
			if indexTruncated {
				// Snapshot writes use snapshots/<snapshot ID>.tar.gz. A point
				// lookup covers those keys even beyond the bounded SQL query.
				id, ok := strings.CutSuffix(strings.TrimPrefix(ref.Key, snapshotPrefix), ".tar.gz")
				if !ok || id == "" || strings.Contains(id, "/") {
					*warnings = append(*warnings, "snapshot index reached the batch limit for "+name)
					break
				}
				indexed, err := s.inventory.GetWorkspaceSnapshot(ctx, id)
				if err != nil && !errors.Is(err, spi.ErrWorkspaceSnapshotNotFound) {
					return err
				}
				if err == nil && indexed.StorageDriver == name {
					continue
				}
			}
			ref.Driver = name
			if !visit(store, ref) {
				return nil
			}
		}
	}
	return ctx.Err()
}

func (s *snapshotManager) appendOrphanSnapshots(ctx context.Context, limit int64, res *pb.ListManagedArtifactsResponse) error {
	s.snapshotMu.Lock()
	defer s.snapshotMu.Unlock()
	return s.scanOrphanSnapshots(ctx, &res.Warnings, func(_ spi.ArtifactStore, ref spi.ArtifactRef) bool {
		path := ref.URI
		if path == "" {
			path = ref.Key
		}
		id := fmt.Sprintf("%x", sha256.Sum256([]byte(ref.Driver+"\x00"+ref.Key)))
		appendArtifact(res, spi.ManagedArtifactRecord{
			ArtifactID: id, Kind: artifactSnapshot, Status: artifactOrphan, Driver: ref.Driver, Path: path,
			ExistsOnDisk: true, Managed: true, SizeBytes: ref.SizeBytes, SHA256: ref.SHA256, CreatedAt: ref.CreatedAt,
		})
		return int64(len(res.Artifacts)) < limit
	})
}

func (s *snapshotManager) pruneSnapshotImports(cutoff time.Time, dry bool) int64 {
	s.importsMu.Lock()
	defer s.importsMu.Unlock()
	var bytes int64
	for id, upload := range s.imports {
		if !upload.updatedAt.After(cutoff) {
			bytes += upload.size
			if !dry {
				s.removeSnapshotImport(id, upload)
			}
		}
	}
	return bytes
}

func (s *snapshotManager) pruneSnapshots(ctx context.Context, now, cutoff time.Time, dry bool, result *pb.RunGCResponse) error {
	s.snapshotMu.Lock()
	defer s.snapshotMu.Unlock()
	const limit = 256
	recs, err := s.inventory.ListExpiredWorkspaceSnapshots(ctx, now, limit)
	if err != nil {
		return err
	}
	if len(recs) == limit {
		result.Warnings = append(result.Warnings, "snapshot GC reached the batch limit")
	}
	for _, rec := range recs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if rec.StorageDriver != presignedStorageDriver {
			store, err := s.artifactStore(rec.StorageDriver)
			if err == nil && !dry {
				err = store.Delete(ctx, snapshotArtifactRef(rec))
			}
			if err != nil {
				result.Warnings = append(result.Warnings, "could not delete expired snapshot blob")
				continue
			}
			result.FreedBytes += rec.SizeBytes
		}
		if !dry {
			// Keep the row if deletion fails so a later pass can retry.
			updateArtifactStatus(ctx, s.inventory, rec.SnapshotID, artifactCleaned)
			if err := s.inventory.DeleteWorkspaceSnapshot(ctx, rec.SnapshotID); err != nil {
				return err
			}
		}
	}
	return s.scanOrphanSnapshots(ctx, &result.Warnings, func(store spi.ArtifactStore, ref spi.ArtifactRef) bool {
		if !ref.CreatedAt.IsZero() && ref.CreatedAt.Before(cutoff) {
			if !dry && store.Delete(ctx, ref) != nil {
				result.Warnings = append(result.Warnings, "could not delete orphan snapshot blob for "+ref.Driver)
			} else {
				result.FreedBytes += ref.SizeBytes
			}
		}
		return true
	})
}
