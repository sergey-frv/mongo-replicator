package replicator

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCheckDBsSame(t *testing.T) {
	want := dbPair{src: "marketplace", dst: "marketplace_v2"}

	err := checkDBs(want, want)

	assert.NoError(t, err)
}

func TestCheckDBs(t *testing.T) {
	want := dbPair{src: "marketplace", dst: "marketplace_v2"}
	for _, c := range []struct {
		name      string
		saved     dbPair
		wantSaved string
	}{
		{"другая база источника", dbPair{src: "a", dst: "marketplace_v2"}, `в чекпойнте "a" → "marketplace_v2"`},
		{"другая база цели", dbPair{src: "marketplace", dst: "marketplace"}, `в чекпойнте "marketplace" → "marketplace"`},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := checkDBs(c.saved, want)

			require.ErrorIs(t, err, ErrDBMismatch)
			assert.Contains(t, err.Error(), c.wantSaved)
			assert.Contains(t, err.Error(), `задано "marketplace" → "marketplace_v2"`)
		})
	}
}
