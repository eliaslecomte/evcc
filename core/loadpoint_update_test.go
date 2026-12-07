package core

import (
	"sync"
	"testing"

	"github.com/evcc-io/evcc/core/settings"
	"github.com/evcc-io/evcc/util"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRequestUpdateCoalescesConcurrentRequests(t *testing.T) {
	ch := make(chan *Loadpoint, 3)
	lps := []*Loadpoint{{lpChan: ch}, {lpChan: ch}, {lpChan: ch}}

	var wg sync.WaitGroup
	for range 10 {
		for _, lp := range lps {
			wg.Go(lp.RequestUpdate)
		}
	}
	wg.Wait()

	require.Len(t, ch, len(lps))
	queued := make([]*Loadpoint, 0, len(lps))
	for range lps {
		queued = append(queued, (<-ch).dequeued())
	}
	assert.ElementsMatch(t, lps, queued)

	for _, lp := range lps {
		lp.RequestUpdate()
		assert.Same(t, lp, (<-ch).dequeued())
	}

	new(Loadpoint).RequestUpdate()
}

func TestRequestUpdateFullQueue(t *testing.T) {
	ch := make(chan *Loadpoint, 1)
	lp1 := &Loadpoint{lpChan: ch}
	lp2 := &Loadpoint{lpChan: ch}

	lp1.RequestUpdate()
	lp2.RequestUpdate()
	assert.Same(t, lp1, (<-ch).dequeued())

	lp2.RequestUpdate()
	require.Len(t, ch, 1)
	assert.Same(t, lp2, (<-ch).dequeued())
}

func TestSmartFeedInPriorityLimitRequestsUpdate(t *testing.T) {
	ch := make(chan *Loadpoint, 3)
	lps := make([]*Loadpoint, cap(ch))
	for i := range lps {
		lps[i] = NewLoadpoint(util.NewLogger("foo"), settings.NewMemorySettings())
		lps[i].lpChan = ch
	}

	low, high := 0.1, 0.3
	for _, tc := range []struct {
		name  string
		limit *float64
	}{
		{"enable", &low},
		{"change", &high},
		{"disable", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, lp := range lps {
				require.NoError(t, lp.SetSmartFeedInPriorityLimit(tc.limit))
			}

			require.Len(t, ch, len(lps))
			for _, lp := range lps {
				assert.Same(t, lp, (<-ch).dequeued())
				assert.Equal(t, tc.limit, lp.GetSmartFeedInPriorityLimit())
				require.NoError(t, lp.SetSmartFeedInPriorityLimit(tc.limit))
			}
			assert.Empty(t, ch, "unchanged limits must not trigger another update")
		})
	}
}
