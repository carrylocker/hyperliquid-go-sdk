package hyperliquid

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync/atomic"
	"time"

	"github.com/shopspring/decimal"
)

const (
	wireMaxDecimals = 8
	perpMaxDecimals = 6
	spotMaxDecimals = 8
	priceSigFigs    = 5
)

var (
	maxWireRoundDiff = decimal.RequireFromString("1e-12")
	lastNonce        atomic.Uint64
)

func nextNonce() uint64 {
	for {
		now := uint64(time.Now().UnixMilli())
		prev := lastNonce.Load()
		next := now
		if next <= prev {
			next = prev + 1
		}
		if lastNonce.CompareAndSwap(prev, next) {
			return next
		}
	}
}

// Exchange is a signed Hyperliquid client for trading actions on POST /exchange.
// It uses an underlying Info client to resolve perp/spot asset IDs and tick/lot precision.
type Exchange struct {
	info            *Info
	signer          Signer
	isMainnet       bool
	vaultAddress    *string
	vaultAddrBytes  []byte
}

// NewExchange creates a signed Exchange client.
// By default it creates an internal Info client; pass WithInfo to share an existing one.
func NewExchange(ctx context.Context, signer Signer, opts ...ExchangeOption) (*Exchange, error) {
	if signer == nil {
		return nil, errors.New("hyperliquid: signer is required")
	}

	var cfg exchangeConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	info := cfg.info
	if info == nil {
		var err error
		info, err = NewInfo(ctx, cfg.infoOpts...)
		if err != nil {
			return nil, fmt.Errorf("create info client: %w", err)
		}
	}

	ex := &Exchange{
		info:      info,
		signer:    signer,
		isMainnet: info.baseURL == MainnetURL,
	}

	if cfg.vaultAddress != "" {
		addrBytes, err := parseAddressBytes(cfg.vaultAddress)
		if err != nil {
			return nil, err
		}
		addr := "0x" + strings.ToLower(strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(cfg.vaultAddress), "0x"), "0X"))
		ex.vaultAddress = &addr
		ex.vaultAddrBytes = addrBytes
	}

	return ex, nil
}

type wireLimitOrderType struct {
	TIF TimeInForce `json:"tif" msgpack:"tif"`
}

type wireOrderType struct {
	Limit *wireLimitOrderType `json:"limit,omitempty" msgpack:"limit,omitempty"`
}

type wireOrder struct {
	Asset      uint32        `json:"a" msgpack:"a"`
	IsBuy      bool          `json:"b" msgpack:"b"`
	Price      string        `json:"p" msgpack:"p"`
	Size       string        `json:"s" msgpack:"s"`
	ReduceOnly bool          `json:"r" msgpack:"r"`
	Type       wireOrderType `json:"t" msgpack:"t"`
	Cloid      *string       `json:"c,omitempty" msgpack:"c,omitempty"`
}

type wireOrderAction struct {
	Type     string      `json:"type" msgpack:"type"`
	Orders   []wireOrder `json:"orders" msgpack:"orders"`
	Grouping string      `json:"grouping" msgpack:"grouping"`
}

type wireUpdateLeverageAction struct {
	Type     string `json:"type" msgpack:"type"`
	Asset    uint32 `json:"asset" msgpack:"asset"`
	IsCross  bool   `json:"isCross" msgpack:"isCross"`
	Leverage uint32 `json:"leverage" msgpack:"leverage"`
}

type exchangePayload struct {
	Action       any       `json:"action"`
	Nonce        uint64    `json:"nonce"`
	Signature    Signature `json:"signature"`
	VaultAddress *string   `json:"vaultAddress,omitempty"`
}

type exchangeRawResponse struct {
	Status   string          `json:"status"`
	Response json.RawMessage `json:"response"`
}

type orderResponseBody struct {
	Type string `json:"type"`
	Data struct {
		Statuses []OrderStatus `json:"statuses"`
	} `json:"data"`
}

// Order places a single order on either perp (e.g. "HYPE") or spot (e.g. "HYPE/USDC" or "@107").
func (e *Exchange) Order(ctx context.Context, req OrderRequest) (*OrderStatus, error) {
	statuses, err := e.BulkOrders(ctx, []OrderRequest{req})
	if err != nil {
		return nil, err
	}
	if len(statuses) == 0 {
		return nil, &APIError{Message: "empty order response statuses"}
	}
	return &statuses[0], nil
}

// BulkOrders places multiple orders atomically in a single signed /exchange request.
func (e *Exchange) BulkOrders(ctx context.Context, reqs []OrderRequest) ([]OrderStatus, error) {
	if len(reqs) == 0 {
		return nil, errors.New("hyperliquid: at least one order is required")
	}

	orders := make([]wireOrder, 0, len(reqs))
	for i, req := range reqs {
		wo, err := e.toWireOrder(req)
		if err != nil {
			return nil, fmt.Errorf("order[%d]: %w", i, err)
		}
		orders = append(orders, wo)
	}

	action := wireOrderAction{
		Type:     "order",
		Orders:   orders,
		Grouping: "na",
	}

	rawResp, err := e.postAction(ctx, action)
	if err != nil {
		return nil, err
	}

	var body orderResponseBody
	if err := json.Unmarshal(rawResp, &body); err != nil {
		return nil, fmt.Errorf("unmarshal order response: %w", err)
	}
	return body.Data.Statuses, nil
}

// MarketOpen places an aggressive IoC limit order with slippage protection for perp or spot.
func (e *Exchange) MarketOpen(ctx context.Context, req MarketOpenRequest) (*OrderStatus, error) {
	if !req.Size.IsPositive() {
		return nil, errors.New("hyperliquid: order size must be positive")
	}

	asset, err := e.info.resolveAsset(req.Coin)
	if err != nil {
		return nil, err
	}

	refPx, err := e.referencePrice(ctx, asset.coin, req.Price)
	if err != nil {
		return nil, err
	}

	slippage := DefaultMarketSlippage
	if req.Slippage != nil {
		slippage = *req.Slippage
	}
	if slippage.IsNegative() {
		return nil, errors.New("hyperliquid: slippage must be non-negative")
	}

	one := decimal.NewFromInt(1)
	var aggPx decimal.Decimal
	if req.IsBuy {
		aggPx = refPx.Mul(one.Add(slippage))
	} else {
		aggPx = refPx.Mul(one.Sub(slippage))
	}

	limitPx := roundPrice(aggPx, asset.szDecimals, asset.isSpot)
	if !limitPx.IsPositive() {
		return nil, fmt.Errorf("hyperliquid: computed market price %s is not positive", limitPx)
	}

	sz := req.Size.Round(int32(asset.szDecimals))
	if !sz.IsPositive() {
		return nil, fmt.Errorf("hyperliquid: rounded order size %s is not positive", sz)
	}

	return e.Order(ctx, OrderRequest{
		Coin:       asset.coin,
		IsBuy:      req.IsBuy,
		Price:      limitPx,
		Size:       sz,
		ReduceOnly: false,
		OrderType:  LimitOrder(TIFIoc),
		Cloid:      req.Cloid,
	})
}

// UpdateLeverage sets cross or isolated leverage for a perp asset (e.g. "HYPE").
func (e *Exchange) UpdateLeverage(ctx context.Context, req UpdateLeverageRequest) error {
	if req.Leverage == 0 {
		return errors.New("hyperliquid: leverage must be positive")
	}

	asset, err := e.info.resolveAsset(req.Coin)
	if err != nil {
		return err
	}
	if asset.isSpot {
		return fmt.Errorf("hyperliquid: cannot update leverage for spot asset %q", req.Coin)
	}

	action := wireUpdateLeverageAction{
		Type:     "updateLeverage",
		Asset:    asset.assetID,
		IsCross:  req.IsCross,
		Leverage: req.Leverage,
	}

	_, err = e.postAction(ctx, action)
	return err
}

func (e *Exchange) referencePrice(ctx context.Context, wireCoin string, override *decimal.Decimal) (decimal.Decimal, error) {
	if override != nil {
		if !override.IsPositive() {
			return decimal.Zero, errors.New("hyperliquid: reference price must be positive")
		}
		return *override, nil
	}

	mids, err := e.info.AllMids(ctx)
	if err != nil {
		return decimal.Zero, fmt.Errorf("fetch allMids: %w", err)
	}
	mid, ok := mids[wireCoin]
	if !ok || !mid.IsPositive() {
		return decimal.Zero, fmt.Errorf("hyperliquid: mid price not found for %q", wireCoin)
	}
	return mid, nil
}

func (e *Exchange) toWireOrder(req OrderRequest) (wireOrder, error) {
	if !req.Price.IsPositive() {
		return wireOrder{}, errors.New("price must be positive")
	}
	if !req.Size.IsPositive() {
		return wireOrder{}, errors.New("size must be positive")
	}
	if req.OrderType.Limit == nil || req.OrderType.Limit.TIF == "" {
		return wireOrder{}, errors.New("limit order type with tif is required")
	}

	asset, err := e.info.resolveAsset(req.Coin)
	if err != nil {
		return wireOrder{}, err
	}
	if asset.isSpot && req.ReduceOnly {
		return wireOrder{}, fmt.Errorf("reduceOnly is not supported for spot asset %q", req.Coin)
	}

	pxWire, err := decimalToWire(req.Price)
	if err != nil {
		return wireOrder{}, fmt.Errorf("invalid price: %w", err)
	}
	szWire, err := decimalToWire(req.Size)
	if err != nil {
		return wireOrder{}, fmt.Errorf("invalid size: %w", err)
	}

	return wireOrder{
		Asset:      asset.assetID,
		IsBuy:      req.IsBuy,
		Price:      pxWire,
		Size:       szWire,
		ReduceOnly: req.ReduceOnly,
		Type: wireOrderType{
			Limit: &wireLimitOrderType{TIF: req.OrderType.Limit.TIF},
		},
		Cloid: req.Cloid,
	}, nil
}

func (e *Exchange) postAction(ctx context.Context, action any) (json.RawMessage, error) {
	nonce := nextNonce()
	sig, err := signL1Action(e.signer, action, e.vaultAddrBytes, nonce, e.isMainnet)
	if err != nil {
		return nil, err
	}

	payload := exchangePayload{
		Action:       action,
		Nonce:        nonce,
		Signature:    sig,
		VaultAddress: e.vaultAddress,
	}

	var resp exchangeRawResponse
	if err := postJSON(ctx, e.info.httpClient, e.info.baseURL+"/exchange", payload, &resp); err != nil {
		return nil, err
	}

	if resp.Status != "ok" {
		var errMsg string
		if err := json.Unmarshal(resp.Response, &errMsg); err != nil {
			errMsg = strings.TrimSpace(string(resp.Response))
		}
		return nil, &APIError{Message: errMsg}
	}

	return resp.Response, nil
}

func decimalToWire(d decimal.Decimal) (string, error) {
	rounded := d.Round(wireMaxDecimals)
	if d.Sub(rounded).Abs().GreaterThanOrEqual(maxWireRoundDiff) {
		return "", fmt.Errorf("value %s exceeds %d wire decimal places", d.String(), wireMaxDecimals)
	}
	s := rounded.StringFixed(wireMaxDecimals)
	if strings.Contains(s, ".") {
		s = strings.TrimRight(s, "0")
		s = strings.TrimRight(s, ".")
	}
	if s == "-0" || s == "" {
		return "0", nil
	}
	return s, nil
}

// roundPrice rounds px to at most 5 significant figures and (maxDecimals - szDecimals) decimal places,
// matching Hyperliquid's perp (6 - szDecimals) and spot (8 - szDecimals) tick rules.
func roundPrice(px decimal.Decimal, szDecimals int, isSpot bool) decimal.Decimal {
	if px.IsZero() {
		return decimal.Zero
	}

	maxDec := perpMaxDecimals
	if isSpot {
		maxDec = spotMaxDecimals
	}
	priceDec := maxDec - szDecimals
	if priceDec < 0 {
		priceDec = 0
	}

	// Integer prices are always allowed regardless of significant figures.
	if px.Equal(px.Truncate(0)) {
		return px
	}

	f, _ := px.Abs().Float64()
	if f == 0 {
		return decimal.Zero
	}
	magnitude := int(math.Floor(math.Log10(f)))
	sigDec := priceSigFigs - 1 - magnitude
	if sigDec < 0 {
		sigDec = 0
	}

	targetDec := min(sigDec, priceDec)
	return px.Round(int32(targetDec))
}
