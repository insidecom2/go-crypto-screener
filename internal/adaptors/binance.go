package adaptors

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
)

type BinanceAdaptor struct {
	Client *http.Client
}

func NewBinance(client *http.Client) *BinanceAdaptor {
	return &BinanceAdaptor{Client: client}
}

func (b *BinanceAdaptor) FetchCloses(ctx context.Context, symbol, interval string, limit int) ([]float64, error) {
	url := fmt.Sprintf("https://data-api.binance.vision/api/v3/klines?symbol=%s&interval=%s&limit=%d", symbol, interval, limit)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := b.Client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("binance status %d", resp.StatusCode)
	}
	var rawKlines [][]any
	if err := json.NewDecoder(resp.Body).Decode(&rawKlines); err != nil {
		return nil, err
	}
	closes := make([]float64, 0, len(rawKlines))
	for _, k := range rawKlines {
		if len(k) < 5 {
			continue
		}
		closeStr, ok := k[4].(string)
		if !ok {
			continue
		}
		val, err := strconv.ParseFloat(closeStr, 64)
		if err != nil {
			continue
		}
		closes = append(closes, val)
	}
	return closes, nil
}
