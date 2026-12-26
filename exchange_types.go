package hyperliquid

import (
	"encoding/json"
	"fmt"

	"github.com/shopspring/decimal"
)

type TimeInForce string

const (
	TIFAlo TimeInForce = "Alo" // Add Liquidity Only (post-only)
	TIFIoc TimeInForce = "Ioc" // Immediate or Cancel
	TIFGtc TimeInForce = "Gtc" // Good til Canceled
)

type LimitOrderType struct {
	TIF TimeInForce `json:"tif"`
}

type OrderType struct {
	Limit *LimitOrderType `json:"limit,omitempty"`
}

// LimitOrder constructs a limit OrderType with the given time-in-force.
func LimitOrder(tif TimeInForce) OrderType {
	return OrderType{
		Limit: &LimitOrderType{TIF: tif},
	}
}

type OrderRequest struct {
	Coin       string          // Perp coin ("HYPE") or spot pair/coin ("HYPE/USDC", "@107")
	IsBuy      bool            // true = buy (long perp / buy spot), false = sell (short perp / sell spot)
	Price      decimal.Decimal // Limit price
	Size       decimal.Decimal // Order size in base asset
	ReduceOnly bool            // Perp reduce-only flag (must be false for spot)
	OrderType  OrderType       // Limit (Alo/Ioc/Gtc)
	Cloid      *string         // Optional 128-bit hex client order ID ("0x...")
}

type MarketOpenRequest struct {
	Coin     string           // Perp coin ("HYPE") or spot pair/coin ("HYPE/USDC", "@107")
	IsBuy    bool             // true = buy, false = sell
	Size     decimal.Decimal  // Order size in base asset
	Price    *decimal.Decimal // Optional reference price (defaults to current mid price)
	Slippage *decimal.Decimal // Optional max slippage fraction (defaults to DefaultMarketSlippage)
	Cloid    *string          // Optional 128-bit hex client order ID
}

type OrderStatus struct {
	Resting *RestingOrder
	Filled  *FilledOrder
	Error   string
}

func (s *OrderStatus) UnmarshalJSON(data []byte) error {
	var str string
	if err := json.Unmarshal(data, &str); err == nil {
		return nil
	}

	var raw struct {
		Resting *RestingOrder `json:"resting"`
		Filled  *FilledOrder  `json:"filled"`
		Error   string        `json:"error"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return fmt.Errorf("unmarshal order status: %w", err)
	}
	s.Resting = raw.Resting
	s.Filled = raw.Filled
	s.Error = raw.Error
	return nil
}

type RestingOrder struct {
	OID   uint64  `json:"oid"`
	Cloid *string `json:"cloid,omitempty"`
}

type FilledOrder struct {
	OID          uint64          `json:"oid"`
	TotalSize    decimal.Decimal `json:"totalSz"`
	AveragePrice decimal.Decimal `json:"avgPx"`
	Cloid        *string         `json:"cloid,omitempty"`
}

type UpdateLeverageRequest struct {
	Coin     string // Perp coin (e.g. "HYPE")
	Leverage uint32
	IsCross  bool
}
