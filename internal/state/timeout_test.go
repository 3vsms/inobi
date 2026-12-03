package state

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTimeoutsCheck(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)

	t.Run("first call is not suppressed", func(t *testing.T) {
		suppressed, err := db.Timeouts().Check(1, "key1", 5*time.Minute)
		require.NoError(t, err)
		assert.False(t, suppressed)
	})

	t.Run("immediate second call is suppressed", func(t *testing.T) {
		_, err := db.Timeouts().Check(1, "key2", 5*time.Minute)
		require.NoError(t, err)

		suppressed, err := db.Timeouts().Check(1, "key2", 5*time.Minute)
		require.NoError(t, err)
		assert.True(t, suppressed)
	})

	t.Run("different keys are independent", func(t *testing.T) {
		_, err := db.Timeouts().Check(1, "keyA", 5*time.Minute)
		require.NoError(t, err)

		suppressed, err := db.Timeouts().Check(1, "keyB", 5*time.Minute)
		require.NoError(t, err)
		assert.False(t, suppressed)
	})

	t.Run("expired timeout allows new alert", func(t *testing.T) {
		key := "expired"
		pastTimeout := time.Now().Add(-time.Minute)
		data, _ := json.Marshal(pastTimeout)
		rawSet(t, db, "t:1:"+key, data)

		suppressed, err := db.Timeouts().Check(1, key, 5*time.Minute)
		require.NoError(t, err)
		assert.False(t, suppressed)
	})

	t.Run("corrupted value treated as no timeout", func(t *testing.T) {
		key := "corrupt"
		rawSet(t, db, "t:1:"+key, []byte("not a timestamp"))

		suppressed, err := db.Timeouts().Check(1, key, 5*time.Minute)
		require.NoError(t, err)
		assert.False(t, suppressed)
	})
}
