package observability

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIsolatedModeRegistries(t *testing.T) {
	for _, write := range []bool{false, true} {
		for range 2 {
			m := NewMetrics(write)
			families, err := m.Registry.Gather()
			require.NoError(t, err)
			names := map[string]bool{}
			for _, f := range families {
				names[f.GetName()] = true
			}
			assert.True(t, names["node_journal_database_size_bytes"])
			assert.Equal(t, write, names["node_journal_events_ingested_total"])
			expected := 2
			if write {
				expected = 10
			}
			assert.Len(t, names, expected)
		}
	}
}
