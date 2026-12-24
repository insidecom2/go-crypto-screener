package screener

import (
	"context"
	"log/slog"
	"time"
)

func StartWorker(ctx context.Context, svc *Service, cache *Cache) {
	runScan := func() {
		slog.Info("screener scan started")
		start := time.Now()

		payload, err := svc.Screen(ctx)
		if err != nil {
			slog.Error("screener scan failed", "err", err)
			old, _ := cache.Get()
			old.LastError = err.Error()
			old.NextUpdateAt = nextAlignedRun(time.Now())
			cache.Set(old)
			return
		}

		cache.Set(payload)
		slog.Info("screener scan completed",
			"duration", time.Since(start).Round(time.Millisecond),
			"bullish", payload.BullishCount,
			"bearish", payload.BearishCount,
		)
	}

	runScan()

	for {
		next := nextAlignedRun(time.Now())
		timer := time.NewTimer(time.Until(next))
		select {
		case <-ctx.Done():
			timer.Stop()
			slog.Info("screener worker stopping")
			return
		case <-timer.C:
			runScan()
		}
	}
}

func nextAlignedRun(now time.Time) time.Time {
	nextMin := (now.Minute()/15 + 1) * 15
	return time.Date(now.Year(), now.Month(), now.Day(), now.Hour(), 0, 0, 0, now.Location()).Add(time.Duration(nextMin) * time.Minute)
}
