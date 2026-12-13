package service

import (
	"errors"
	"slices"
	"testing"

	kservice "github.com/kardianos/service"
)

type unitFixture struct {
	kservice.Service
	installErr, uninstallErr error
	removed                  bool
}

func (f *unitFixture) Install() error   { return f.installErr }
func (f *unitFixture) Uninstall() error { f.removed = true; return f.uninstallErr }

func TestUserUnitDefaultTarget(t *testing.T) {
	failed := errors.New("manager unavailable")
	existing := errors.New("unit already present")
	rollback := errors.New("could not remove new unit")
	for _, tc := range []struct {
		name                             string
		installErr, addErr, uninstallErr error
	}{
		{"new", nil, nil, nil}, {"existing", existing, nil, nil}, {"target error", nil, failed, nil}, {"rollback error", nil, failed, rollback},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manager := &unitFixture{installErr: tc.installErr, uninstallErr: tc.uninstallErr}
			called := false
			unit := &userUnit{Service: manager, name: "agentd-test.service", add: func(args ...string) error {
				called = true
				if !slices.Equal(args, []string{"--user", "add-wants", "default.target", "agentd-test.service"}) {
					t.Fatal(args)
				}
				return tc.addErr
			}}
			err := unit.Install()
			if called != (tc.installErr == nil) || manager.removed != (tc.addErr != nil) ||
				errors.Is(err, failed) != (tc.addErr != nil) || errors.Is(err, existing) != (tc.installErr != nil) ||
				errors.Is(err, rollback) != (tc.uninstallErr != nil) || (err == nil) != (tc.name == "new") {
				t.Fatalf("called=%t removed=%t err=%v", called, manager.removed, err)
			}
		})
	}
}
