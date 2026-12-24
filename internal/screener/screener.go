package screener

import (
	"context"
	"crypto-screener/internal/adaptors"
	"math"
	"sort"
	"strings"
	"sync"
	"time"
)

type ScreenedCoin struct {
	Symbol           string  `json:"symbol"`
	Name             string  `json:"name"`
	BinancePair      string  `json:"binance_pair"`
	ClosePrice       float64 `json:"close_price"`
	EMA20            float64 `json:"ema_20"`
	EMA50            float64 `json:"ema_50"`
	RSI14            float64 `json:"rsi_14"`
	PercentChange1h  float64 `json:"percent_change_1h"`
	PercentChange24h float64 `json:"percent_change_24h"`
	PercentChange7d  float64 `json:"percent_change_7d"`
	Volume24hUSD     float64 `json:"volume_24h_usd"`
}

type ScreenerPayload struct {
	UpdatedAt    time.Time      `json:"updated_at"`
	NextUpdateAt time.Time      `json:"next_update_at"`
	Timeframe    string         `json:"timeframe"`
	BullishCount int            `json:"bullish_count"`
	BearishCount int            `json:"bearish_count"`
	BullishCoins []ScreenedCoin `json:"bullish_coins"`
	BearishCoins []ScreenedCoin `json:"bearish_coins"`
	LastError    string         `json:"last_error,omitempty"`
}

var stablecoins = map[string]bool{
	"USDT": true, "USDC": true, "DAI": true, "FDUSD": true,
	"USDE": true, "TUSD": true, "PYUSD": true, "USDD": true,
}

const (
	UpdateInterval = 15 * time.Minute
	timeframe      = "4h"
	candleLimit    = 150
)

type Service struct {
	cmc     *adaptors.CmcAdaptor
	binance *adaptors.BinanceAdaptor
}

func NewService(cmc *adaptors.CmcAdaptor, binance *adaptors.BinanceAdaptor) *Service {
	return &Service{cmc: cmc, binance: binance}
}

func (s *Service) Screen(ctx context.Context) (ScreenerPayload, error) {
	coins, err := s.cmc.FetchListings(ctx)
	if err != nil {
		return ScreenerPayload{}, err
	}

	const minVolume24h = 5_000_000
	const minMarketCap = 50_000_000

	var bullishCandidates []adaptors.Coin
	var bearishCandidates []adaptors.Coin

	for _, c := range coins {
		if stablecoins[strings.ToUpper(c.Symbol)] {
			continue
		}
		q, ok := c.Quote["USD"]
		if !ok || q.Volume24h < minVolume24h || q.MarketCap < minMarketCap {
			continue
		}
		if q.PercentChange7d > 3.0 && q.PercentChange24h > 2.0 && q.PercentChange1h > -0.5 {
			bullishCandidates = append(bullishCandidates, c)
		}
		if q.PercentChange7d < -3.0 && q.PercentChange24h < -2.0 && q.PercentChange1h < 0.5 {
			bearishCandidates = append(bearishCandidates, c)
		}
	}

	bullishResults := s.enrichAndFilter(ctx, bullishCandidates, true)
	bearishResults := s.enrichAndFilter(ctx, bearishCandidates, false)

	sort.Slice(bullishResults, func(i, j int) bool {
		return bullishResults[i].PercentChange24h > bullishResults[j].PercentChange24h
	})
	sort.Slice(bearishResults, func(i, j int) bool {
		return bearishResults[i].PercentChange24h < bearishResults[j].PercentChange24h
	})

	now := time.Now()
	return ScreenerPayload{
		UpdatedAt:    now,
		NextUpdateAt: now.Add(UpdateInterval),
		Timeframe:    timeframe,
		BullishCount: len(bullishResults),
		BearishCount: len(bearishResults),
		BullishCoins: bullishResults,
		BearishCoins: bearishResults,
	}, nil
}

func (s *Service) enrichAndFilter(ctx context.Context, candidates []adaptors.Coin, isBullish bool) []ScreenedCoin {
	var wg sync.WaitGroup
	var mu sync.Mutex
	results := make([]ScreenedCoin, 0)
	sem := make(chan struct{}, 5)

	for _, coin := range candidates {
		wg.Add(1)
		go func(c adaptors.Coin) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return
			}

			pair := strings.ToUpper(c.Symbol) + "USDT"
			closes, err := s.binance.FetchCloses(ctx, pair, timeframe, candleLimit)
			if err != nil || len(closes) < 55 {
				return
			}

			ema20 := calculateEMA(closes, 20)
			ema50 := calculateEMA(closes, 50)
			rsi14 := calculateRSI(closes, 14)
			lastClose := closes[len(closes)-1]

			passed := false
			if isBullish {
				if lastClose > ema20 && ema20 > ema50 && rsi14 >= 50.0 && rsi14 <= 72.0 {
					passed = true
				}
			} else {
				if lastClose < ema20 && ema20 < ema50 && rsi14 <= 50.0 && rsi14 >= 28.0 {
					passed = true
				}
			}

			if !passed {
				return
			}

			q := c.Quote["USD"]
			mu.Lock()
			results = append(results, ScreenedCoin{
				Symbol:           c.Symbol,
				Name:             c.Name,
				BinancePair:      pair,
				ClosePrice:       roundFloat(lastClose, 6),
				EMA20:            roundFloat(ema20, 6),
				EMA50:            roundFloat(ema50, 6),
				RSI14:            roundFloat(rsi14, 2),
				PercentChange1h:  roundFloat(q.PercentChange1h, 2),
				PercentChange24h: roundFloat(q.PercentChange24h, 2),
				PercentChange7d:  roundFloat(q.PercentChange7d, 2),
				Volume24hUSD:     roundFloat(q.Volume24h, 2),
			})
			mu.Unlock()
		}(coin)
	}

	wg.Wait()
	return results
}

func calculateEMA(prices []float64, period int) float64 {
	if len(prices) < period {
		return 0
	}
	var sum float64
	for i := 0; i < period; i++ {
		sum += prices[i]
	}
	ema := sum / float64(period)
	multiplier := 2.0 / float64(period+1)
	for i := period; i < len(prices); i++ {
		ema = (prices[i]-ema)*multiplier + ema
	}
	return ema
}

func calculateRSI(prices []float64, period int) float64 {
	if len(prices) <= period {
		return 0
	}
	var gainSum, lossSum float64
	for i := 1; i <= period; i++ {
		diff := prices[i] - prices[i-1]
		if diff >= 0 {
			gainSum += diff
		} else {
			lossSum += math.Abs(diff)
		}
	}
	avgGain := gainSum / float64(period)
	avgLoss := lossSum / float64(period)
	for i := period + 1; i < len(prices); i++ {
		diff := prices[i] - prices[i-1]
		var currentGain, currentLoss float64
		if diff >= 0 {
			currentGain = diff
		} else {
			currentLoss = math.Abs(diff)
		}
		avgGain = ((avgGain * float64(period-1)) + currentGain) / float64(period)
		avgLoss = ((avgLoss * float64(period-1)) + currentLoss) / float64(period)
	}
	if avgLoss == 0 {
		return 100.0
	}
	rs := avgGain / avgLoss
	return 100.0 - (100.0 / (1.0 + rs))
}

func roundFloat(val float64, precision int) float64 {
	ratio := math.Pow(10, float64(precision))
	return math.Round(val*ratio) / ratio
}
