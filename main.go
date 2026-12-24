package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/labstack/echo/middleware"
	"github.com/labstack/echo/v4"
)

// --- โครงสร้างข้อมูล CoinMarketCap ---
type CMCResponse struct {
	Data []Coin `json:"data"`
}

type Coin struct {
	ID     int              `json:"id"`
	Name   string           `json:"name"`
	Symbol string           `json:"symbol"`
	Quote  map[string]Quote `json:"quote"`
}

type Quote struct {
	Price            float64 `json:"price"`
	Volume24h        float64 `json:"volume_24h"`
	PercentChange1h  float64 `json:"percent_change_1h"`
	PercentChange24h float64 `json:"percent_change_24h"`
	PercentChange7d  float64 `json:"percent_change_7d"`
	MarketCap        float64 `json:"market_cap"`
}

// --- โครงสร้างข้อมูลที่จะส่งออกผ่าน REST API ---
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

// --- Thread-Safe In-Memory Cache ---
type ScreenerCache struct {
	mu   sync.RWMutex
	data ScreenerPayload
}

func (c *ScreenerCache) Set(payload ScreenerPayload) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.data = payload
}

func (c *ScreenerCache) Get() ScreenerPayload {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.data
}

var stablecoins = map[string]bool{
	"USDT": true, "USDC": true, "DAI": true, "FDUSD": true,
	"USDE": true, "TUSD": true, "PYUSD": true, "USDD": true,
}

const (
	updateInterval = 15 * time.Minute
	timeframe      = "4h"
	candleLimit    = 150
)

func main() {
	apiKey := os.Getenv("CMC_API_KEY")
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	cache := &ScreenerCache{
		data: ScreenerPayload{
			Timeframe:    timeframe,
			BullishCoins: []ScreenedCoin{},
			BearishCoins: []ScreenedCoin{},
		},
	}
	client := &http.Client{Timeout: 15 * time.Second}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 1. เริ่มต้น Background Worker (อัปเดตทุก 15 นาที)
	go startWorker(ctx, client, cache, apiKey)

	// 2. ตั้งค่า Echo Instance และ Middleware
	e := echo.New()
	e.HideBanner = true
	e.Use(middleware.Logger())
	e.Use(middleware.Recover())
	e.Use(middleware.CORS())

	// 3. กำหนด REST API Routes
	e.GET("/health", func(c echo.Context) error {
		return c.JSON(http.StatusOK, map[string]string{"status": "ok"})
	})

	v1 := e.Group("/api/v1")
	{
		v1.GET("/screener", func(c echo.Context) error {
			return c.JSON(http.StatusOK, cache.Get())
		})

		v1.GET("/screener/bullish", func(c echo.Context) error {
			data := cache.Get()
			coins := applyLimit(data.BullishCoins, c.QueryParam("limit"))
			return c.JSON(http.StatusOK, map[string]any{
				"updated_at": data.UpdatedAt,
				"timeframe":  data.Timeframe,
				"count":      len(coins),
				"coins":      coins,
			})
		})

		v1.GET("/screener/bearish", func(c echo.Context) error {
			data := cache.Get()
			coins := applyLimit(data.BearishCoins, c.QueryParam("limit"))
			return c.JSON(http.StatusOK, map[string]any{
				"updated_at": data.UpdatedAt,
				"timeframe":  data.Timeframe,
				"count":      len(coins),
				"coins":      coins,
			})
		})
	}

	// 4. รัน Echo Server พร้อม Graceful Shutdown
	go func() {
		if err := e.Start(":" + port); err != nil && err != http.ErrServerClosed {
			e.Logger.Fatalf("Shutting down server due to error: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("Shutting down Echo server gracefully...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := e.Shutdown(shutdownCtx); err != nil {
		e.Logger.Fatal(err)
	}
}

func applyLimit(coins []ScreenedCoin, limitParam string) []ScreenedCoin {
	if limitParam == "" {
		return coins
	}
	limit, err := strconv.Atoi(limitParam)
	if err != nil || limit <= 0 || limit >= len(coins) {
		return coins
	}
	return coins[:limit]
}

func startWorker(ctx context.Context, client *http.Client, cache *ScreenerCache, apiKey string) {
	runScan := func() {
		log.Println("[Worker] Starting 4h market scan...")
		start := time.Now()

		payload, err := performMarketScan(ctx, client, apiKey)
		if err != nil {
			log.Printf("[Worker] Scan failed: %v", err)
			old := cache.Get()
			old.LastError = err.Error()
			old.NextUpdateAt = time.Now().Add(updateInterval)
			cache.Set(old)
			return
		}

		cache.Set(payload)
		log.Printf("[Worker] Scan completed in %v | Bullish: %d, Bearish: %d",
			time.Since(start).Round(time.Millisecond), payload.BullishCount, payload.BearishCount)
	}

	runScan()

	ticker := time.NewTicker(updateInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Println("[Worker] Stopping background worker...")
			return
		case <-ticker.C:
			runScan()
		}
	}
}

func performMarketScan(ctx context.Context, client *http.Client, apiKey string) (ScreenerPayload, error) {
	cmcURL := "https://coinmarketcap.com"
	if apiKey == "" {
		cmcURL = "https://coinmarketcap.com"
	}

	coins, err := fetchCMCCoins(ctx, client, cmcURL, apiKey)
	if err != nil {
		return ScreenerPayload{}, err
	}

	const minVolume24h = 5_000_000  // $5M
	const minMarketCap = 50_000_000 // $50M

	var bullishCandidates []Coin
	var bearishCandidates []Coin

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

	bullishResults := enrichAndFilter(ctx, client, bullishCandidates, timeframe, candleLimit, true)
	bearishResults := enrichAndFilter(ctx, client, bearishCandidates, timeframe, candleLimit, false)

	sort.Slice(bullishResults, func(i, j int) bool {
		return bullishResults[i].PercentChange24h > bullishResults[j].PercentChange24h
	})
	sort.Slice(bearishResults, func(i, j int) bool {
		return bearishResults[i].PercentChange24h < bearishResults[j].PercentChange24h
	})

	now := time.Now()
	return ScreenerPayload{
		UpdatedAt:    now,
		NextUpdateAt: now.Add(updateInterval),
		Timeframe:    timeframe,
		BullishCount: len(bullishResults),
		BearishCount: len(bearishResults),
		BullishCoins: bullishResults,
		BearishCoins: bearishResults,
	}, nil
}

func fetchCMCCoins(ctx context.Context, client *http.Client, url, apiKey string) ([]Coin, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	if apiKey != "" {
		req.Header.Set("X-CMC_PRO_API_KEY", apiKey)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("CMC status %d: %s", resp.StatusCode, string(body))
	}

	var res CMCResponse
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return nil, err
	}
	return res.Data, nil
}

func enrichAndFilter(ctx context.Context, client *http.Client, candidates []Coin, interval string, limit int, isBullish bool) []ScreenedCoin {
	var wg sync.WaitGroup
	var mu sync.Mutex
	results := make([]ScreenedCoin, 0)
	sem := make(chan struct{}, 5)

	for _, coin := range candidates {
		wg.Add(1)
		go func(c Coin) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return
			}

			pair := strings.ToUpper(c.Symbol) + "USDT"
			closes, err := fetchBinanceCloses(ctx, client, pair, interval, limit)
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

			if passed {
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
			}
		}(coin)
	}

	wg.Wait()
	return results
}

func fetchBinanceCloses(ctx context.Context, client *http.Client, symbol, interval string, limit int) ([]float64, error) {
	url := fmt.Sprintf("binance.vision", symbol, interval, limit)
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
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
		if closeStr, ok := k[4].(string); ok {
			if val, err := strconv.ParseFloat(closeStr, 64); err == nil {
				closes = append(closes, val)
			}
		}
	}
	return closes, nil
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
