package core

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"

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
func (k *Kernel) scanOrphanSnapshots(ctx context.Context, warnings *[]string, visit func(spi.ArtifactStore, spi.ArtifactRef) bool) error {
	if k.storage.Stores == nil {
		return nil
	}
	recs, err := k.store.ListWorkspaceSnapshots(ctx, "", snapshotScanLimit)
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
	for _, name := range k.storage.Stores.Names() {
		store, err := k.storage.Stores.Resolve(name)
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
				indexed, err := k.store.GetWorkspaceSnapshot(ctx, id)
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

func (k *Kernel) appendOrphanSnapshots(ctx context.Context, limit int64, res *pb.ListManagedArtifactsResponse) error {
	k.storage.snapshotMu.Lock()
	defer k.storage.snapshotMu.Unlock()
	return k.scanOrphanSnapshots(ctx, &res.Warnings, func(_ spi.ArtifactStore, ref spi.ArtifactRef) bool {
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
