package adaptors

import (
	"context"
	"crypto-screener/configs"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
)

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

type CmcAdaptor struct {
	ApiKey string
	Client *http.Client
}

func NewCmc(config *configs.Config, client *http.Client) *CmcAdaptor {
	return &CmcAdaptor{
		ApiKey: config.ApiKey,
		Client: client,
	}
}

func (a *CmcAdaptor) FetchListings(ctx context.Context) ([]Coin, error) {
	if a.ApiKey == "" {
		return nil, errors.New("apikey notfound")
	}

	url := "https://pro-api.coinmarketcap.com/v1/cryptocurrency/listings/latest?limit=200&convert=USD"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-CMC_PRO_API_KEY", a.ApiKey)

	resp, err := a.Client.Do(req)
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
