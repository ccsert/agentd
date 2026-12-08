package spi

import (
	"testing"
)

type registryDriver struct {
	RuntimeDriver
	id string
}

func (d *registryDriver) ID() string { return d.id }

func TestRuntimeRegistryUpsertAndUnregister(t *testing.T) {
	r := NewRuntimeRegistry()
	first, second := &registryDriver{id: "fixture"}, &registryDriver{id: "fixture"}
	r.MustRegister(first)
	if err := r.Register(second); err == nil {
		t.Fatal("duplicate register succeeded")
	}
	if err := r.Upsert(second); err != nil {
		t.Fatal(err)
	}
	if got, ok := r.Get("fixture"); !ok || got != second {
		t.Fatal("upsert did not replace driver")
	}
	if !r.Unregister("fixture") || r.Unregister("fixture") || len(r.IDs()) != 0 {
		t.Fatal("unregister did not remove driver")
	}
	if err := r.Upsert(first); err != nil {
		t.Fatal(err)
	}
	if r.Upsert(nil) == nil || r.Upsert(&registryDriver{}) == nil {
		t.Fatal("accepted a driver without an ID")
	}
}
