package google_chat

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mr-karan/calert/internal/metrics"
	alertmgrtmpl "github.com/prometheus/alertmanager/template"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const rotationTTL = time.Hour

// newRotatingChat builds a group-mode provider with thread rotation enabled
// and returns a function that moves both the provider clock and, for the
// Redis backend, the key expiry clock forward.
func newRotatingChat(t *testing.T, endpoint, backend string) (*GoogleChatManager, func(time.Duration)) {
	t.Helper()
	var mr *miniredis.Miniredis
	var redisAddr string
	if backend == "redis" {
		mr = miniredis.RunT(t)
		redisAddr = mr.Addr()
	}
	chat, err := NewGoogleChat(GoogleChatOpts{
		Log:             slog.New(slog.NewJSONHandler(os.Stdout, nil)),
		Metrics:         metrics.New("calert"),
		Endpoint:        endpoint,
		Room:            "test",
		Template:        "../../../static/message-group.tmpl",
		ThreadingMode:   ThreadingModeGroup,
		ThreadTTL:       rotationTTL,
		ThreadRotation:  true,
		DedupWindow:     time.Minute,
		MaxAlertsPerMsg: 10,
		RedisAddress:    redisAddr,
	})
	require.NoError(t, err)

	var offset time.Duration
	chat.now = func() time.Time { return time.Now().Add(offset) }
	return chat, func(d time.Duration) {
		offset += d
		if mr != nil {
			mr.FastForward(d)
		}
	}
}

func alertStartedAt(a alertmgrtmpl.Alert, startsAt time.Time) alertmgrtmpl.Alert {
	a.StartsAt = startsAt
	return a
}

func TestGroupThreadRotation(t *testing.T) {
	for _, backend := range groupModeBackends() {
		t.Run(backend, func(t *testing.T) { testGroupThreadRotation(t, backend) })
	}
}

func testGroupThreadRotation(t *testing.T, backend string) {
	start := time.Date(2026, 6, 12, 9, 0, 0, 0, time.UTC)

	t.Run("a group that goes silent for thread_ttl starts a new thread", func(t *testing.T) {
		srv := newCapturingServer()
		defer srv.Close()
		chat, advance := newRotatingChat(t, srv.URL, backend)

		require.NoError(t, chat.Push(context.Background(), groupPayload(groupAlert("a", "firing", "node1"))))
		require.NoError(t, chat.Push(context.Background(), groupPayload(groupAlert("a", "resolved", "node1"))))

		advance(rotationTTL)
		require.NoError(t, chat.Push(context.Background(), groupPayload(
			alertStartedAt(groupAlert("a", "firing", "node1"), start.Add(7*24*time.Hour)),
		)))

		keys := srv.keys()
		require.Len(t, keys, 3)
		assert.Equal(t, keys[0], keys[1], "the resolve stays in the incident thread")
		assert.NotEqual(t, keys[1], keys[2], "a recurrence after the TTL must not reuse the old thread")
		assert.NotEqual(t, threadKeyForGroup(chat.Room(), groupPayload().GroupKey), keys[0])
	})

	t.Run("every post slides the window, even when the first alert is gone", func(t *testing.T) {
		srv := newCapturingServer()
		defer srv.Close()
		chat, advance := newRotatingChat(t, srv.URL, backend)

		require.NoError(t, chat.Push(context.Background(), groupPayload(groupAlert("a", "firing", "node1"))))

		// Each later payload holds only an alert that started after the
		// thread was opened, so the thread can only come from stored state.
		for i, fp := range []string{"b", "c", "d"} {
			advance(rotationTTL * 3 / 4)
			require.NoError(t, chat.Push(context.Background(), groupPayload(
				alertStartedAt(groupAlert(fp, "firing", "node-"+fp), start.Add(time.Duration(i+1)*time.Hour)),
			)))
		}

		keys := srv.keys()
		require.Len(t, keys, 4)
		for _, key := range keys[1:] {
			assert.Equal(t, keys[0], key, "a group that keeps posting within the TTL keeps its thread")
		}
	})

	t.Run("a refire within the TTL reuses the thread", func(t *testing.T) {
		srv := newCapturingServer()
		defer srv.Close()
		chat, advance := newRotatingChat(t, srv.URL, backend)

		require.NoError(t, chat.Push(context.Background(), groupPayload(groupAlert("a", "firing", "node1"))))
		require.NoError(t, chat.Push(context.Background(), groupPayload(groupAlert("a", "resolved", "node1"))))
		advance(rotationTTL / 2)
		require.NoError(t, chat.Push(context.Background(), groupPayload(
			alertStartedAt(groupAlert("a", "firing", "node1"), start.Add(30*time.Minute)),
		)))

		keys := srv.keys()
		require.Len(t, keys, 3)
		assert.Equal(t, keys[0], keys[2])
	})

	t.Run("an ongoing group keeps its thread when state is lost", func(t *testing.T) {
		srv := newCapturingServer()
		defer srv.Close()
		payload := groupPayload(groupAlert("a", "firing", "node1"))

		// Two providers with separate stores stand in for a restart.
		before, _ := newRotatingChat(t, srv.URL, backend)
		after, _ := newRotatingChat(t, srv.URL, backend)
		require.NoError(t, before.Push(context.Background(), payload))
		require.NoError(t, after.Push(context.Background(), payload))

		keys := srv.keys()
		require.Len(t, keys, 2)
		assert.Equal(t, keys[0], keys[1])
	})
}

func TestGroupThreadRotationIsOptIn(t *testing.T) {
	srv := newCapturingServer()
	defer srv.Close()
	chat := newGroupModeChatStore(t, srv.URL, "memory")
	chat.threadTTL = time.Nanosecond
	chat.groupStore = newMemoryStore(chat.lo, time.Nanosecond)

	payload := groupPayload(groupAlert("a", "firing", "node1"))
	require.NoError(t, chat.Push(context.Background(), payload))
	time.Sleep(time.Millisecond)
	require.NoError(t, chat.Push(context.Background(), groupPayload(groupAlert("b", "firing", "node2"))))

	expected := threadKeyForGroup(chat.Room(), payload.GroupKey)
	assert.Equal(t, []string{expected, expected}, srv.keys())
}

func TestThreadEpochOf(t *testing.T) {
	now := time.Date(2026, 6, 20, 0, 0, 0, 0, time.UTC)
	early := time.Date(2026, 6, 12, 9, 0, 0, 0, time.UTC)

	stored := groupState{lastPost: now, threadEpoch: early.Add(-time.Hour)}
	assert.Equal(t, stored.threadEpoch, threadEpochOf(stored, groupPayload(groupAlert("a", "firing", "node1")), now),
		"a stored epoch wins over the payload")

	// State written before rotation was enabled keeps the stable thread
	// until it expires, so enabling rotation never splits a live thread.
	legacy := groupState{lastPost: now}
	assert.True(t, threadEpochOf(legacy, groupPayload(groupAlert("a", "firing", "node1")), now).IsZero())

	payload := groupPayload(
		alertStartedAt(groupAlert("a", "firing", "node1"), early.Add(time.Hour)),
		alertStartedAt(groupAlert("b", "firing", "node2"), early),
	)
	assert.Equal(t, early, threadEpochOf(groupState{}, payload, now), "no state: earliest alert start")

	assert.Equal(t, now, threadEpochOf(groupState{}, groupPayload(alertStartedAt(groupAlert("a", "firing", "node1"), time.Time{})), now),
		"no state and no start time: fall back to the clock")
}
