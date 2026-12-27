package metrics

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStorageGrowthAndForecast(t *testing.T) {
	const day = 86400
	points := []StoragePoint{{TS: 0, Bytes: 1 << 60}, {TS: day, Bytes: 1<<60 + 3<<20}, {TS: 3 * day, Bytes: 1<<60 + 9<<20}}
	assert.Nil(t, StorageGrowth(points[:2]))
	slope := StorageGrowth(points)
	require.NotNil(t, slope)
	assert.InDelta(t, 3<<20, *slope, 0.01)
	profile := FilesystemProfile{Current: Filesystem{Available: 1 << 45}, Growth: slope}
	assert.EqualValues(t, 3650, *profile.forecast())
	for _, growth := range []float64{-1, 0, 1 << 20} {
		profile.Growth = &growth
		assert.Nil(t, profile.forecast())
	}
	profile.Growth = nil
	assert.Nil(t, profile.forecast())
	profile.Current.Available = 0
	assert.Zero(t, *profile.forecast())
}
