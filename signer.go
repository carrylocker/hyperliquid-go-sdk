package hyperliquid

import (
	"crypto/ecdsa"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/ethereum/go-ethereum/crypto"
)

// Signature holds an ECDSA secp256k1 signature (r, s, v) for Hyperliquid /exchange actions.
type Signature struct {
	R string `json:"r"`
	S string `json:"s"`
	V byte   `json:"v"`
}

// Signer signs 32-byte EIP-712 digests on behalf of a wallet or API agent.
type Signer interface {
	Address() string
	Sign(digest [32]byte) (Signature, error)
}

type privateKeySigner struct {
	key     *ecdsa.PrivateKey
	address string
}

// NewPrivateKeySigner creates a Signer from a hex-encoded secp256k1 private key (with or without "0x" prefix).
func NewPrivateKeySigner(hexKey string) (Signer, error) {
	cleaned := strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(hexKey), "0x"), "0X")
	key, err := crypto.HexToECDSA(cleaned)
	if err != nil {
		return nil, fmt.Errorf("hyperliquid: parse private key: %w", err)
	}
	return &privateKeySigner{
		key:     key,
		address: crypto.PubkeyToAddress(key.PublicKey).Hex(),
	}, nil
}

func (s *privateKeySigner) Address() string {
	return s.address
}

func (s *privateKeySigner) Sign(digest [32]byte) (Signature, error) {
	sig, err := crypto.Sign(digest[:], s.key)
	if err != nil {
		return Signature{}, fmt.Errorf("hyperliquid: sign digest: %w", err)
	}
	return Signature{
		R: "0x" + hex.EncodeToString(sig[:32]),
		S: "0x" + hex.EncodeToString(sig[32:64]),
		V: sig[64] + 27,
	}, nil
}
