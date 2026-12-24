package screener

import "sync"

type Cache struct {
	mu   sync.RWMutex
	data ScreenerPayload
}

func NewCache() *Cache {
	return &Cache{
		data: ScreenerPayload{
			Timeframe:    timeframe,
			BullishCoins: []ScreenedCoin{},
			BearishCoins: []ScreenedCoin{},
		},
	}
}

func (c *Cache) Set(payload ScreenerPayload) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.data = payload
}

func (c *Cache) Get() (ScreenerPayload, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.data, !c.data.UpdatedAt.IsZero()
}
