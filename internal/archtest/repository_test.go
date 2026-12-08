package archtest

import "testing"

func TestMicrokernelRepositoryGuardrails(t *testing.T) {
	t.Run("boundaries", TestMicrokernelBoundaries)
	t.Run("code discipline", TestGoCodeDiscipline)
}
