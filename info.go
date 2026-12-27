package hyperliquid

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/shopspring/decimal"
)

const spotAssetOffset = 10000

type assetEntry struct {
	assetID    uint32
	coin       string
	szDecimals int
	isSpot     bool
}

// Info is a read-only Hyperliquid client for /info REST queries and WebSocket subscriptions.
// On initialization it caches perp and spot metadata to resolve names ("HYPE", "HYPE/USDC", "@107")
// into wire coin identifiers, asset IDs, and szDecimals.
type Info struct {
	baseURL        string
	wsURL          string
	httpClient     *http.Client
	wsReconnect    bool
	wsPingInterval time.Duration

	mu               sync.RWMutex
	nameToCoin       map[string]string
	coinToAsset      map[string]assetEntry
	tokenIndexToName map[int]string

	wsMu sync.Mutex
	ws   *wsManager
}

// NewInfo creates an Info client and loads perp and spot metadata unless pre-supplied via options.
func NewInfo(ctx context.Context, opts ...InfoOption) (*Info, error) {
	cfg := infoConfig{
		baseURL:        MainnetURL,
		wsPingInterval: DefaultWSPingInterval,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	baseURL := strings.TrimRight(cfg.baseURL, "/")
	if baseURL == "" {
		baseURL = MainnetURL
	}

	wsURL := cfg.wsURL
	if wsURL == "" {
		wsURL = deriveWSURL(baseURL)
	}

	httpClient := cfg.httpClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: DefaultHTTPTimeout}
	}

	wsPingInterval := cfg.wsPingInterval
	if wsPingInterval <= 0 {
		wsPingInterval = DefaultWSPingInterval
	}

	info := &Info{
		baseURL:          baseURL,
		wsURL:            wsURL,
		httpClient:       httpClient,
		wsReconnect:      cfg.wsReconnect,
		wsPingInterval:   wsPingInterval,
		nameToCoin:       make(map[string]string),
		coinToAsset:      make(map[string]assetEntry),
		tokenIndexToName: make(map[int]string),
	}

	meta := cfg.meta
	if meta == nil {
		var err error
		meta, err = info.Meta(ctx)
		if err != nil {
			return nil, fmt.Errorf("load meta: %w", err)
		}
	}

	spotMeta := cfg.spotMeta
	if spotMeta == nil {
		var err error
		spotMeta, err = info.SpotMeta(ctx)
		if err != nil {
			return nil, fmt.Errorf("load spotMeta: %w", err)
		}
	}

	info.loadMetadata(meta, spotMeta)
	return info, nil
}

// Close shuts down the shared WebSocket manager if it was started.
func (i *Info) Close() error {
	i.wsMu.Lock()
	mgr := i.ws
	i.ws = nil
	i.wsMu.Unlock()

	if mgr != nil {
		mgr.close()
	}
	return nil
}

// Meta fetches perpetual exchange metadata (POST /info type="meta").
func (i *Info) Meta(ctx context.Context) (*Meta, error) {
	var resp Meta
	if err := i.postInfo(ctx, struct {
		Type string `json:"type"`
	}{Type: "meta"}, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// SpotMeta fetches spot exchange metadata (POST /info type="spotMeta").
func (i *Info) SpotMeta(ctx context.Context) (*SpotMeta, error) {
	var resp SpotMeta
	if err := i.postInfo(ctx, struct {
		Type string `json:"type"`
	}{Type: "spotMeta"}, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// AllMids returns current mid prices keyed by wire coin name (POST /info type="allMids").
func (i *Info) AllMids(ctx context.Context) (map[string]decimal.Decimal, error) {
	var raw map[string]string
	if err := i.postInfo(ctx, struct {
		Type string `json:"type"`
	}{Type: "allMids"}, &raw); err != nil {
		return nil, err
	}

	mids := make(map[string]decimal.Decimal, len(raw))
	for coin, pxStr := range raw {
		px, err := decimal.NewFromString(pxStr)
		if err != nil {
			return nil, fmt.Errorf("parse mid price for %q (%q): %w", coin, pxStr, err)
		}
		mids[coin] = px
	}
	return mids, nil
}

// FundingHistory fetches settled hourly funding rate payouts for a perp coin
// (POST /info type="fundingHistory"). Returns up to 500 records starting from startTime (unix ms).
func (i *Info) FundingHistory(ctx context.Context, coin string, startTime int64, endTime *int64) ([]FundingHistory, error) {
	resolvedCoin, err := i.resolveCoin(coin)
	if err != nil {
		return nil, err
	}

	var resp []FundingHistory
	if err := i.postInfo(ctx, struct {
		Type      string `json:"type"`
		Coin      string `json:"coin"`
		StartTime int64  `json:"startTime"`
		EndTime   *int64 `json:"endTime,omitempty"`
	}{
		Type:      "fundingHistory",
		Coin:      resolvedCoin,
		StartTime: startTime,
		EndTime:   endTime,
	}, &resp); err != nil {
		return nil, err
	}
	return resp, nil
}

// AllBorrowLendReserveStates fetches protocol-wide Portfolio Margin / borrow-lend reserve states
// for all configured tokens (POST /info type="allBorrowLendReserveStates").
func (i *Info) AllBorrowLendReserveStates(ctx context.Context) ([]BorrowLendReserveState, error) {
	var rawPairs [][]json.RawMessage
	if err := i.postInfo(ctx, struct {
		Type string `json:"type"`
	}{Type: "allBorrowLendReserveStates"}, &rawPairs); err != nil {
		return nil, err
	}

	reserves := make([]BorrowLendReserveState, 0, len(rawPairs))
	for idx, pair := range rawPairs {
		if len(pair) != 2 {
			return nil, fmt.Errorf("unexpected borrowLend reserve entry[%d] length %d", idx, len(pair))
		}

		var token int
		if err := json.Unmarshal(pair[0], &token); err != nil {
			return nil, fmt.Errorf("unmarshal reserve[%d] token index: %w", idx, err)
		}

		var state BorrowLendReserveState
		if err := json.Unmarshal(pair[1], &state); err != nil {
			return nil, fmt.Errorf("unmarshal reserve[%d] state: %w", idx, err)
		}

		state.Token = token
		state.TokenName = i.resolveTokenName(token)
		reserves = append(reserves, state)
	}
	return reserves, nil
}

func (i *Info) loadMetadata(meta *Meta, spotMeta *SpotMeta) {
	nameToCoin := make(map[string]string)
	coinToAsset := make(map[string]assetEntry)
	tokenIndexToName := make(map[int]string)

	if spotMeta != nil {
		tokenByIndex := make(map[int]SpotToken, len(spotMeta.Tokens))
		for _, tok := range spotMeta.Tokens {
			tokenByIndex[tok.Index] = tok
			tokenIndexToName[tok.Index] = tok.Name
		}

		for _, spot := range spotMeta.Universe {
			assetID := uint32(spotAssetOffset + spot.Index)
			baseTok, okBase := tokenByIndex[spot.Tokens[0]]
			quoteTok, okQuote := tokenByIndex[spot.Tokens[1]]

			szDecimals := 0
			if okBase {
				szDecimals = baseTok.SzDecimals
			}

			nameToCoin[spot.Name] = spot.Name
			coinToAsset[spot.Name] = assetEntry{
				assetID:    assetID,
				coin:       spot.Name,
				szDecimals: szDecimals,
				isSpot:     true,
			}

			if okBase && okQuote {
				pair := baseTok.Name + "/" + quoteTok.Name
				if _, exists := nameToCoin[pair]; !exists {
					nameToCoin[pair] = spot.Name
				}
			}
		}
	}

	if meta != nil {
		for idx, asset := range meta.Universe {
			nameToCoin[asset.Name] = asset.Name
			coinToAsset[asset.Name] = assetEntry{
				assetID:    uint32(idx),
				coin:       asset.Name,
				szDecimals: asset.SzDecimals,
				isSpot:     false,
			}
		}
	}

	i.mu.Lock()
	i.nameToCoin = nameToCoin
	i.coinToAsset = coinToAsset
	i.tokenIndexToName = tokenIndexToName
	i.mu.Unlock()
}

func (i *Info) resolveTokenName(tokenIndex int) string {
	i.mu.RLock()
	name := i.tokenIndexToName[tokenIndex]
	i.mu.RUnlock()
	return name
}

func (i *Info) resolveCoin(name string) (string, error) {
	i.mu.RLock()
	coin, ok := i.nameToCoin[name]
	i.mu.RUnlock()
	if !ok {
		return "", fmt.Errorf("%w: %q", ErrAssetNotFound, name)
	}
	return coin, nil
}

func (i *Info) resolveAsset(name string) (assetEntry, error) {
	i.mu.RLock()
	coin, ok := i.nameToCoin[name]
	if !ok {
		i.mu.RUnlock()
		return assetEntry{}, fmt.Errorf("%w: %q", ErrAssetNotFound, name)
	}
	entry, ok := i.coinToAsset[coin]
	i.mu.RUnlock()
	if !ok {
		return assetEntry{}, fmt.Errorf("%w: %q", ErrAssetNotFound, name)
	}
	return entry, nil
}

func (i *Info) postInfo(ctx context.Context, payload any, out any) error {
	return postJSON(ctx, i.httpClient, i.baseURL+"/info", payload, out)
}

func postJSON(ctx context.Context, client *http.Client, endpoint string, payload any, out any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("http post %s: %w", endpoint, err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read response %s: %w", endpoint, err)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &APIError{
			StatusCode: resp.StatusCode,
			Message:    strings.TrimSpace(string(respBody)),
		}
	}

	if out != nil {
		if err := json.Unmarshal(respBody, out); err != nil {
			return fmt.Errorf("unmarshal response %s: %w", endpoint, err)
		}
	}
	return nil
}

func deriveWSURL(baseURL string) string {
	switch {
	case strings.HasPrefix(baseURL, "https://"):
		return "wss://" + strings.TrimPrefix(baseURL, "https://") + "/ws"
	case strings.HasPrefix(baseURL, "http://"):
		return "ws://" + strings.TrimPrefix(baseURL, "http://") + "/ws"
	default:
		return MainnetWSURL
	}
}
