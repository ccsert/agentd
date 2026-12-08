package spi_test

import (
	"reflect"
	"testing"

	"agentd.dev/agentd/internal/spi"
)

type namedArtifactStore struct {
	spi.ArtifactStore
	name string
}

func (s *namedArtifactStore) Name() string { return s.name }

func TestArtifactStoreRegistry(t *testing.T) {
	reg := spi.NewArtifactStoreRegistry("local")
	local := &namedArtifactStore{name: "local"}
	if _, err := reg.Resolve(""); err == nil {
		t.Fatal("resolved unregistered default")
	}
	reg.MustRegister(local)
	if err := reg.Register(local); err == nil {
		t.Fatal("registered duplicate")
	}
	if err := reg.Register(&namedArtifactStore{}); err == nil {
		t.Fatal("registered unnamed store")
	}
	for _, name := range []string{"", "local"} {
		if got, err := reg.Resolve(name); got != local || err != nil {
			t.Fatalf("Resolve(%q) = %v, %v", name, got, err)
		}
	}
	if _, err := reg.Resolve("unknown"); err == nil {
		t.Fatal("resolved unknown driver")
	}
	reg.MustRegister(&namedArtifactStore{name: "backup"})
	if names := reg.Names(); !reflect.DeepEqual(names, []string{"backup", "local"}) {
		t.Fatalf("names = %v", names)
	}
}
