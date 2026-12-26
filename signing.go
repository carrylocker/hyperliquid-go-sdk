package hyperliquid

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/ethereum/go-ethereum/crypto"
	"github.com/vmihailenco/msgpack/v5"
)

const (
	eip712DomainType = "EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)"
	l1AgentType      = "Agent(string source,bytes32 connectionId)"
)

var (
	l1DomainSeparator = computeL1DomainSeparator()
	l1AgentTypeHash   = crypto.Keccak256([]byte(l1AgentType))
)

func computeL1DomainSeparator() []byte {
	var chainID [32]byte
	binary.BigEndian.PutUint64(chainID[24:], 1337)
	var zeroAddr [32]byte

	return crypto.Keccak256(
		crypto.Keccak256([]byte(eip712DomainType)),
		crypto.Keccak256([]byte("Exchange")),
		crypto.Keccak256([]byte("1")),
		chainID[:],
		zeroAddr[:],
	)
}

func actionHash(action any, vaultAddress []byte, nonce uint64) ([32]byte, error) {
	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)
	enc.UseCompactInts(true)
	if err := enc.Encode(action); err != nil {
		return [32]byte{}, fmt.Errorf("marshal msgpack action: %w", err)
	}
	actionBytes := buf.Bytes()

	payload := make([]byte, 0, len(actionBytes)+9+len(vaultAddress))
	payload = append(payload, actionBytes...)
	payload = binary.BigEndian.AppendUint64(payload, nonce)
	if len(vaultAddress) == 0 {
		payload = append(payload, 0x00)
	} else {
		payload = append(payload, 0x01)
		payload = append(payload, vaultAddress...)
	}

	var hash [32]byte
	copy(hash[:], crypto.Keccak256(payload))
	return hash, nil
}

func l1PhantomAgentDigest(connectionID [32]byte, isMainnet bool) [32]byte {
	source := "b"
	if isMainnet {
		source = "a"
	}

	agentHash := crypto.Keccak256(
		l1AgentTypeHash,
		crypto.Keccak256([]byte(source)),
		connectionID[:],
	)

	var digest [32]byte
	copy(digest[:], crypto.Keccak256([]byte{0x19, 0x01}, l1DomainSeparator, agentHash))
	return digest
}

func signL1Action(signer Signer, action any, vaultAddress []byte, nonce uint64, isMainnet bool) (Signature, error) {
	connID, err := actionHash(action, vaultAddress, nonce)
	if err != nil {
		return Signature{}, err
	}
	digest := l1PhantomAgentDigest(connID, isMainnet)
	return signer.Sign(digest)
}

func parseAddressBytes(addr string) ([]byte, error) {
	cleaned := strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(addr), "0x"), "0X")
	b, err := hex.DecodeString(cleaned)
	if err != nil || len(b) != 20 {
		return nil, fmt.Errorf("hyperliquid: invalid address %q", addr)
	}
	return b, nil
}
