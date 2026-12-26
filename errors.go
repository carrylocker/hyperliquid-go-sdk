package hyperliquid

import (
	"errors"
	"fmt"
)

var (
	ErrAssetNotFound        = errors.New("hyperliquid: asset not found")
	ErrSubscriptionNotFound = errors.New("hyperliquid: subscription not found")
)

// APIError represents an error returned by the Hyperliquid HTTP or WebSocket API.
type APIError struct {
	StatusCode int
	Message    string
}

func (e *APIError) Error() string {
	if e.StatusCode > 0 {
		return fmt.Sprintf("hyperliquid: api error (status %d): %s", e.StatusCode, e.Message)
	}
	return fmt.Sprintf("hyperliquid: api error: %s", e.Message)
}
