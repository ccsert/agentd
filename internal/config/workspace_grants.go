package config

import "errors"

// ValidateWorkspaceGrants runs before profile startup to avoid reconciling a
// shared profile on an invalid desktop invocation.
func (c Config) ValidateWorkspaceGrants(localOnly bool) error {
	if !localOnly || !c.LocalAuth || c.TrustTier != "personal" || c.ListenAddr != "auto" {
		return errors.New("workspace grants require personal mode with --local --local-auth --listen auto")
	}
	return nil
}
