package main

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"syscall"

	"github.com/codefly-dev/service-python/pkg/hop"
)

// hopEntry is the ASGI entry Hypercorn and the image's CMD serve: it wraps
// src.main:app in src.hop.HopAdmission, which verifies every call in every
// protocol the listener speaks against the procedure the hop signed for. This
// agent writes it on create, sync, update, start and image build
// (service-python pkg/hop states what this boundary does and does not cover).
var hopEntry = hop.Entry{Agent: "python-connect", Server: "hypercorn"}

// hopPolicy is how Init, Start, Build and Deploy answer a project without the
// stack the entry imports. This agent's scaffold has carried the admission
// from its first version, so there is no installed base to give a window to:
// the zero Policy refuses from the start.
var hopPolicy = hop.Policy{}

// writeHopEntry writes the entry into dir unless it already holds exactly
// that. Hypercorn's reloader restarts the application when a loaded module's
// modification time moves, so rewriting identical bytes on every Start would
// restart a running service for nothing; a hand edit is replaced by
// Entry.Write, and a package shadowing the entry is refused by it.
func writeHopEntry(dir string) error {
	current, err := os.ReadFile(filepath.Join(dir, hop.EntryModule))
	if err == nil && bytes.Equal(current, []byte(hopEntry.Source())) && !shadowed(dir) {
		return nil
	}
	return hopEntry.Write(dir)
}

// shadowed reports whether a regular package of the entry's name sits beside
// it, which Python would import instead of the module; Entry.Write refuses it
// with what to do. A namespace directory (no __init__.py) loses to the module
// and shadows nothing. A path that cannot be read counts as shadowed, so Write
// is what reports it.
func shadowed(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, "codefly_hop_entry", "__init__.py"))
	return err == nil || !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ENOTDIR)
}
