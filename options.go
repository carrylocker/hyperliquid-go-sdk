package hyperliquid

import (
	"net/http"
	"time"

	"github.com/shopspring/decimal"
)

const (
	MainnetURL   = "https://api.hyperliquid.xyz"
	TestnetURL   = "https://api.hyperliquid-testnet.xyz"
	MainnetWSURL = "wss://api.hyperliquid.xyz/ws"
	TestnetWSURL = "wss://api.hyperliquid-testnet.xyz/ws"

	DefaultHTTPTimeout    = 1 * time.Minute
	DefaultWSPingInterval = 50 * time.Second
)

var DefaultMarketSlippage = decimal.RequireFromString("0.05")

type infoConfig struct {
	baseURL        string
	wsURL          string
	httpClient     *http.Client
	wsReconnect    bool
	wsPingInterval time.Duration
	meta           *Meta
	spotMeta       *SpotMeta
}

// InfoOption configures an Info client.
type InfoOption func(*infoConfig)

// WithBaseURL overrides the HTTP API base URL (defaults to MainnetURL).
func WithBaseURL(url string) InfoOption {
	return func(c *infoConfig) {
		c.baseURL = url
	}
}

// WithWSURL overrides the WebSocket URL (derived from base URL by default).
func WithWSURL(url string) InfoOption {
	return func(c *infoConfig) {
		c.wsURL = url
	}
}

// WithHTTPClient sets a custom *http.Client for /info requests.
func WithHTTPClient(client *http.Client) InfoOption {
	return func(c *infoConfig) {
		c.httpClient = client
	}
}

// WithWSReconnect enables automatic WebSocket reconnection and resubscription (like Rust InfoClient::with_reconnect).
func WithWSReconnect(enabled bool) InfoOption {
	return func(c *infoConfig) {
		c.wsReconnect = enabled
	}
}

// WithWSPingInterval sets the interval for sending {"method":"ping"} heartbeats (defaults to 50s).
func WithWSPingInterval(interval time.Duration) InfoOption {
	return func(c *infoConfig) {
		c.wsPingInterval = interval
	}
}

// WithMeta supplies pre-fetched perp metadata instead of querying /info on startup.
func WithMeta(meta *Meta) InfoOption {
	return func(c *infoConfig) {
		c.meta = meta
	}
}

// WithSpotMeta supplies pre-fetched spot metadata instead of querying /info on startup.
func WithSpotMeta(spotMeta *SpotMeta) InfoOption {
	return func(c *infoConfig) {
		c.spotMeta = spotMeta
	}
}

type exchangeConfig struct {
	info         *Info
	infoOpts     []InfoOption
	vaultAddress string
}

// ExchangeOption configures an Exchange client.
type ExchangeOption func(*exchangeConfig)

// WithInfo reuses an existing Info client and its metadata cache inside Exchange.
func WithInfo(info *Info) ExchangeOption {
	return func(c *exchangeConfig) {
		c.info = info
	}
}

// WithInfoOptions passes options to the internal Info client created when WithInfo is not used.
func WithInfoOptions(opts ...InfoOption) ExchangeOption {
	return func(c *exchangeConfig) {
		c.infoOpts = append(c.infoOpts, opts...)
	}
}

// WithVaultAddress routes signed /exchange actions through the specified vault or subaccount.
func WithVaultAddress(address string) ExchangeOption {
	return func(c *exchangeConfig) {
		c.vaultAddress = address
	}
}
