package hyperliquid

import "github.com/shopspring/decimal"

type Meta struct {
	Universe []AssetMeta `json:"universe"`
}

type AssetMeta struct {
	Name         string `json:"name"`
	SzDecimals   int    `json:"szDecimals"`
	MaxLeverage  uint32 `json:"maxLeverage"`
	OnlyIsolated bool   `json:"onlyIsolated,omitempty"`
}

type SpotMeta struct {
	Universe []SpotAssetMeta `json:"universe"`
	Tokens   []SpotToken     `json:"tokens"`
}

type SpotAssetMeta struct {
	Name        string `json:"name"`
	Tokens      [2]int `json:"tokens"`
	Index       int    `json:"index"`
	IsCanonical bool   `json:"isCanonical"`
}

type SpotToken struct {
	Name        string `json:"name"`
	SzDecimals  int    `json:"szDecimals"`
	WeiDecimals int    `json:"weiDecimals"`
	Index       int    `json:"index"`
	TokenID     string `json:"tokenId"`
	IsCanonical bool   `json:"isCanonical"`
}

// L2Book represents an L2 order book snapshot from the l2Book WebSocket channel.
type L2Book struct {
	Coin   string       `json:"coin"`
	Time   int64        `json:"time"`   // Unix timestamp in milliseconds
	Levels [2][]L2Level `json:"levels"` // Levels[0] = bids, Levels[1] = asks
}

type L2Level struct {
	Price decimal.Decimal `json:"px"`
	Size  decimal.Decimal `json:"sz"`
	Count uint32          `json:"n"`
}

// FundingHistory represents a single settled hourly funding rate payout for a perp coin.
type FundingHistory struct {
	Coin        string          `json:"coin"`
	FundingRate decimal.Decimal `json:"fundingRate"`
	Premium     decimal.Decimal `json:"premium"`
	Time        int64           `json:"time"` // Unix timestamp in milliseconds
}

// BorrowLendReserveState represents a protocol-wide Portfolio Margin / borrow-lend reserve state.
type BorrowLendReserveState struct {
	Token            int             `json:"token"`
	TokenName        string          `json:"tokenName,omitempty"`
	BorrowYearlyRate decimal.Decimal `json:"borrowYearlyRate"`
	SupplyYearlyRate decimal.Decimal `json:"supplyYearlyRate"`
	Balance          decimal.Decimal `json:"balance"`
	Utilization      decimal.Decimal `json:"utilization"`
	OraclePrice      decimal.Decimal `json:"oraclePx"`
	LTV              decimal.Decimal `json:"ltv"`
	TotalSupplied    decimal.Decimal `json:"totalSupplied"`
	TotalBorrowed    decimal.Decimal `json:"totalBorrowed"`
}
