package app

import "agentd.dev/agentd/internal/spi"

// The two embedded interfaces select the wrapper's method set. SPI callers
// use type assertions, so advertising an unsupported method changes behavior.
type workspaceMethods0_0 interface {
	spi.WorkspaceProvider
}
type workspaceMethods0_1 interface {
	spi.WorkspaceProvider
	spi.WorkspaceCleaner
}
type workspaceMethods0_2 interface {
	spi.WorkspaceProvider
	spi.WorkspaceInspector
}
type workspaceMethods0_3 interface {
	spi.WorkspaceProvider
	spi.WorkspaceCleaner
	spi.WorkspaceInspector
}
type workspaceMethods0_4 interface {
	spi.WorkspaceProvider
	spi.WorkspaceDiffer
}
type workspaceMethods0_5 interface {
	spi.WorkspaceProvider
	spi.WorkspaceCleaner
	spi.WorkspaceDiffer
}
type workspaceMethods0_6 interface {
	spi.WorkspaceProvider
	spi.WorkspaceInspector
	spi.WorkspaceDiffer
}
type workspaceMethods0_7 interface {
	spi.WorkspaceProvider
	spi.WorkspaceCleaner
	spi.WorkspaceInspector
	spi.WorkspaceDiffer
}
type workspaceMethods1_1 interface {
	spi.WorkspaceMerger
}
type workspaceMethods1_2 interface {
	spi.WorkspaceMergeApplier
}
type workspaceMethods1_3 interface {
	spi.WorkspaceMerger
	spi.WorkspaceMergeApplier
}
type workspaceMethods1_4 interface {
	spi.WorkspacePruner
}
type workspaceMethods1_5 interface {
	spi.WorkspaceMerger
	spi.WorkspacePruner
}
type workspaceMethods1_6 interface {
	spi.WorkspaceMergeApplier
	spi.WorkspacePruner
}
type workspaceMethods1_7 interface {
	spi.WorkspaceMerger
	spi.WorkspaceMergeApplier
	spi.WorkspacePruner
}

func wrapWorkspace(g *pluginGeneration, provider spi.WorkspaceProvider) spi.WorkspaceProvider {
	w := &pluginWorkspace{WorkspaceProvider: provider, generation: g}
	w.cleaner, _ = provider.(spi.WorkspaceCleaner)
	if w.cleaner != nil {
		w.prepared = make(map[string]string)
		w.operations = make(map[string]bool)
	}
	mask := 0
	if _, ok := provider.(spi.WorkspaceCleaner); ok {
		mask |= 1
	}
	if _, ok := provider.(spi.WorkspaceInspector); ok {
		mask |= 2
	}
	if _, ok := provider.(spi.WorkspaceDiffer); ok {
		mask |= 4
	}
	if _, ok := provider.(spi.WorkspaceMerger); ok {
		mask |= 8
	}
	if _, ok := provider.(spi.WorkspaceMergeApplier); ok {
		mask |= 16
	}
	if _, ok := provider.(spi.WorkspacePruner); ok {
		mask |= 32
	}
	switch mask {
	case 0:
		return struct{ workspaceMethods0_0 }{w}
	case 1:
		return struct{ workspaceMethods0_1 }{w}
	case 2:
		return struct{ workspaceMethods0_2 }{w}
	case 3:
		return struct{ workspaceMethods0_3 }{w}
	case 4:
		return struct{ workspaceMethods0_4 }{w}
	case 5:
		return struct{ workspaceMethods0_5 }{w}
	case 6:
		return struct{ workspaceMethods0_6 }{w}
	case 7:
		return struct{ workspaceMethods0_7 }{w}
	case 8:
		return struct {
			workspaceMethods0_0
			workspaceMethods1_1
		}{w, w}
	case 9:
		return struct {
			workspaceMethods0_1
			workspaceMethods1_1
		}{w, w}
	case 10:
		return struct {
			workspaceMethods0_2
			workspaceMethods1_1
		}{w, w}
	case 11:
		return struct {
			workspaceMethods0_3
			workspaceMethods1_1
		}{w, w}
	case 12:
		return struct {
			workspaceMethods0_4
			workspaceMethods1_1
		}{w, w}
	case 13:
		return struct {
			workspaceMethods0_5
			workspaceMethods1_1
		}{w, w}
	case 14:
		return struct {
			workspaceMethods0_6
			workspaceMethods1_1
		}{w, w}
	case 15:
		return struct {
			workspaceMethods0_7
			workspaceMethods1_1
		}{w, w}
	case 16:
		return struct {
			workspaceMethods0_0
			workspaceMethods1_2
		}{w, w}
	case 17:
		return struct {
			workspaceMethods0_1
			workspaceMethods1_2
		}{w, w}
	case 18:
		return struct {
			workspaceMethods0_2
			workspaceMethods1_2
		}{w, w}
	case 19:
		return struct {
			workspaceMethods0_3
			workspaceMethods1_2
		}{w, w}
	case 20:
		return struct {
			workspaceMethods0_4
			workspaceMethods1_2
		}{w, w}
	case 21:
		return struct {
			workspaceMethods0_5
			workspaceMethods1_2
		}{w, w}
	case 22:
		return struct {
			workspaceMethods0_6
			workspaceMethods1_2
		}{w, w}
	case 23:
		return struct {
			workspaceMethods0_7
			workspaceMethods1_2
		}{w, w}
	case 24:
		return struct {
			workspaceMethods0_0
			workspaceMethods1_3
		}{w, w}
	case 25:
		return struct {
			workspaceMethods0_1
			workspaceMethods1_3
		}{w, w}
	case 26:
		return struct {
			workspaceMethods0_2
			workspaceMethods1_3
		}{w, w}
	case 27:
		return struct {
			workspaceMethods0_3
			workspaceMethods1_3
		}{w, w}
	case 28:
		return struct {
			workspaceMethods0_4
			workspaceMethods1_3
		}{w, w}
	case 29:
		return struct {
			workspaceMethods0_5
			workspaceMethods1_3
		}{w, w}
	case 30:
		return struct {
			workspaceMethods0_6
			workspaceMethods1_3
		}{w, w}
	case 31:
		return struct {
			workspaceMethods0_7
			workspaceMethods1_3
		}{w, w}
	case 32:
		return struct {
			workspaceMethods0_0
			workspaceMethods1_4
		}{w, w}
	case 33:
		return struct {
			workspaceMethods0_1
			workspaceMethods1_4
		}{w, w}
	case 34:
		return struct {
			workspaceMethods0_2
			workspaceMethods1_4
		}{w, w}
	case 35:
		return struct {
			workspaceMethods0_3
			workspaceMethods1_4
		}{w, w}
	case 36:
		return struct {
			workspaceMethods0_4
			workspaceMethods1_4
		}{w, w}
	case 37:
		return struct {
			workspaceMethods0_5
			workspaceMethods1_4
		}{w, w}
	case 38:
		return struct {
			workspaceMethods0_6
			workspaceMethods1_4
		}{w, w}
	case 39:
		return struct {
			workspaceMethods0_7
			workspaceMethods1_4
		}{w, w}
	case 40:
		return struct {
			workspaceMethods0_0
			workspaceMethods1_5
		}{w, w}
	case 41:
		return struct {
			workspaceMethods0_1
			workspaceMethods1_5
		}{w, w}
	case 42:
		return struct {
			workspaceMethods0_2
			workspaceMethods1_5
		}{w, w}
	case 43:
		return struct {
			workspaceMethods0_3
			workspaceMethods1_5
		}{w, w}
	case 44:
		return struct {
			workspaceMethods0_4
			workspaceMethods1_5
		}{w, w}
	case 45:
		return struct {
			workspaceMethods0_5
			workspaceMethods1_5
		}{w, w}
	case 46:
		return struct {
			workspaceMethods0_6
			workspaceMethods1_5
		}{w, w}
	case 47:
		return struct {
			workspaceMethods0_7
			workspaceMethods1_5
		}{w, w}
	case 48:
		return struct {
			workspaceMethods0_0
			workspaceMethods1_6
		}{w, w}
	case 49:
		return struct {
			workspaceMethods0_1
			workspaceMethods1_6
		}{w, w}
	case 50:
		return struct {
			workspaceMethods0_2
			workspaceMethods1_6
		}{w, w}
	case 51:
		return struct {
			workspaceMethods0_3
			workspaceMethods1_6
		}{w, w}
	case 52:
		return struct {
			workspaceMethods0_4
			workspaceMethods1_6
		}{w, w}
	case 53:
		return struct {
			workspaceMethods0_5
			workspaceMethods1_6
		}{w, w}
	case 54:
		return struct {
			workspaceMethods0_6
			workspaceMethods1_6
		}{w, w}
	case 55:
		return struct {
			workspaceMethods0_7
			workspaceMethods1_6
		}{w, w}
	case 56:
		return struct {
			workspaceMethods0_0
			workspaceMethods1_7
		}{w, w}
	case 57:
		return struct {
			workspaceMethods0_1
			workspaceMethods1_7
		}{w, w}
	case 58:
		return struct {
			workspaceMethods0_2
			workspaceMethods1_7
		}{w, w}
	case 59:
		return struct {
			workspaceMethods0_3
			workspaceMethods1_7
		}{w, w}
	case 60:
		return struct {
			workspaceMethods0_4
			workspaceMethods1_7
		}{w, w}
	case 61:
		return struct {
			workspaceMethods0_5
			workspaceMethods1_7
		}{w, w}
	case 62:
		return struct {
			workspaceMethods0_6
			workspaceMethods1_7
		}{w, w}
	case 63:
		return struct {
			workspaceMethods0_7
			workspaceMethods1_7
		}{w, w}
	}
	panic("invalid workspace capability mask")
}
