package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/codefly-dev/service-python/pkg/hop"
)

// Hypercorn's reloader restarts the application when a loaded module's
// modification time moves, so an entry that already holds exactly the agent's
// bytes is left alone; an edited one, or a package shadowing it, is replaced.
func TestTheEntryIsRewrittenOnlyWhenItDiffers(t *testing.T) {
	dir := t.TempDir()
	entry := filepath.Join(dir, hop.EntryModule)
	require.NoError(t, writeHopEntry(dir))
	past := time.Now().Add(-time.Hour).Truncate(time.Second)
	require.NoError(t, os.Chtimes(entry, past, past))

	require.NoError(t, writeHopEntry(dir))
	info, err := os.Stat(entry)
	require.NoError(t, err)
	require.True(t, info.ModTime().Equal(past), "an identical entry was rewritten, which restarts a running service")

	require.NoError(t, os.WriteFile(entry, []byte("# edited\n"), 0o644))
	require.NoError(t, writeHopEntry(dir))
	content, err := os.ReadFile(entry)
	require.NoError(t, err)
	require.Equal(t, hopEntry.Source(), string(content))

	// A namespace directory of the entry's name shadows nothing and stays.
	namespace := filepath.Join(dir, "codefly_hop_entry")
	require.NoError(t, os.MkdirAll(namespace, 0o755))
	require.NoError(t, writeHopEntry(dir))
	require.DirExists(t, namespace)

	// A regular package would be imported instead of the entry: refused, and
	// left as the author made it.
	require.NoError(t, os.WriteFile(filepath.Join(namespace, "__init__.py"), []byte("app = None\n"), 0o644))
	require.ErrorContains(t, writeHopEntry(dir), "rename or move that directory")
	require.FileExists(t, filepath.Join(namespace, "__init__.py"))
}
