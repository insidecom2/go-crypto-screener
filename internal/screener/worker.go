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
			old.NextUpdateAt = time.Now().Add(UpdateInterval)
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

	ticker := time.NewTicker(UpdateInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			slog.Info("screener worker stopping")
			return
		case <-ticker.C:
			runScan()
		}
	}
}
