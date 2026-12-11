package gitworktree

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func BenchmarkSnapshotSource(b *testing.B) {
	const files = 1024
	source := b.TempDir()
	for i := range files {
		name := filepath.Join(source, fmt.Sprintf("file-%04d.txt", i))
		data := fmt.Appendf(nil, "Distinct snapshot contents for file %04d\n", i)
		if err := os.WriteFile(name, data, 0600); err != nil {
			b.Fatal(err)
		}
	}
	root, err := os.OpenRoot(source)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = root.Close() })
	for _, name := range []string{"cold", "warm"} {
		b.Run(name, func(b *testing.B) {
			repo := b.TempDir()
			p := New("", "").WithScratchDir(b.TempDir())
			ctx := b.Context()
			if err := runGit(ctx, repo, "init", "--bare", "--object-format=sha1"); err != nil {
				b.Fatal(err)
			}
			snapshot := func() {
				b.Helper()
				if _, err := p.snapshotSource(ctx, repo, root, ""); err != nil {
					b.Fatal(err)
				}
			}
			if name == "warm" {
				snapshot()
			}
			objects := filepath.Join(repo, "objects")
			for b.Loop() {
				snapshot()
				if name == "cold" {
					b.StopTimer()
					if err := os.RemoveAll(objects); err != nil {
						b.Fatal(err)
					}
					if err := os.Mkdir(objects, 0700); err != nil {
						b.Fatal(err)
					}
					b.StartTimer()
				}
			}
		})
	}
}
