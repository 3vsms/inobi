package state

import (
	"testing"

	"github.com/dgraph-io/badger/v4"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSources(t *testing.T) {
	t.Parallel()
	type pos struct {
		Offset int64 `json:"offset"`
	}
	tests := []struct {
		name      string
		raw       []byte
		save      *pos
		wantFound bool
		want      pos
	}{
		{name: "missing"},
		{name: "saved", save: &pos{Offset: 42}, wantFound: true, want: pos{Offset: 42}},
		{name: "undecodable", raw: []byte("{"), wantFound: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			db, err := Open(Options{InMemory: true})
			require.NoError(t, err)
			t.Cleanup(func() { db.Close() }) //nolint:errcheck
			if tt.raw != nil {
				require.NoError(t, db.updateAt([][]byte{sourceKey("file:/x")}, func(txn *badger.Txn) error {
					return txn.Set(sourceKey("file:/x"), tt.raw)
				}))
			}
			if tt.save != nil {
				require.NoError(t, db.Sources().Save("file:/x", tt.save))
			}
			var got pos
			found, err := db.Sources().Load("file:/x", &got)
			require.NoError(t, err)
			assert.Equal(t, tt.wantFound, found)
			if found {
				assert.Equal(t, tt.want, got)
			}
		})
	}
}
