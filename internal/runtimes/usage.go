package runtimes

// Value projects an optional wire field to its Protobuf scalar value.
func Value[T any](field *T) (v T) {
	if field != nil {
		return *field
	}
	return v
}
