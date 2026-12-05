package main

import (
	"crypto/ecdsa"
	"encoding/hex"
	"fmt"
	"math/big"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/common/math"
	geth "github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/signer/core/apitypes"
)

// kv is an ordered request-parameter key/value pair. AsterDex Futures V3's
// EIP-712 signature is computed over a raw, non-URL-encoded "key=value&..."
// string built from the exact parameter order the request is sent in — order
// must be preserved end-to-end between the signed string and the actual wire
// request, matching AsterDex's official futures-v3-demo reference.
type kv struct {
	Key   string
	Value string
}

var (
	nonceMu      sync.Mutex
	nonceLastSec int64
	nonceCounter int64
)

// nextNonce returns a microsecond-scale, monotonically increasing nonce:
// unixSeconds*1_000_000 + a per-second counter. Matches the official Aster
// demo's getNonce() so nonces stay monotonic even across multiple signatures
// issued within the same wall-clock second.
func nextNonce() int64 {
	nonceMu.Lock()
	defer nonceMu.Unlock()
	nowSec := time.Now().Unix()
	if nowSec == nonceLastSec {
		nonceCounter++
	} else {
		nonceLastSec = nowSec
		nonceCounter = 0
	}
	return nowSec*1_000_000 + nonceCounter
}

// buildRawQueryString concatenates params as "key=value&key=value..." with NO
// URL encoding. This exact (unencoded) string is what gets EIP-712 signed.
func buildRawQueryString(params []kv) string {
	parts := make([]string, len(params))
	for i, p := range params {
		parts[i] = p.Key + "=" + p.Value
	}
	return strings.Join(parts, "&")
}

// buildQueryString URL-encodes params for the actual HTTP request, preserving
// the same key order used for signing. net/url's Values.Encode always sorts
// keys alphabetically, which would desynchronize the signed string from the
// wire request, so it is deliberately not used here.
func buildQueryString(params []kv) string {
	parts := make([]string, len(params))
	for i, p := range params {
		parts[i] = p.Key + "=" + url.QueryEscape(p.Value)
	}
	return strings.Join(parts, "&")
}

// eip712TypedData builds the "Message{msg:string}" typed-data structure that
// AsterDex Futures V3 expects for signing, wrapping the raw query string.
func eip712TypedData(domain EIP712Domain, rawQueryString string) apitypes.TypedData {
	return apitypes.TypedData{
		Types: apitypes.Types{
			"EIP712Domain": []apitypes.Type{
				{Name: "name", Type: "string"},
				{Name: "version", Type: "string"},
				{Name: "chainId", Type: "uint256"},
				{Name: "verifyingContract", Type: "address"},
			},
			"Message": []apitypes.Type{
				{Name: "msg", Type: "string"},
			},
		},
		PrimaryType: "Message",
		Domain: apitypes.TypedDataDomain{
			Name:              domain.Name,
			Version:           domain.Version,
			ChainId:           (*math.HexOrDecimal256)(big.NewInt(domain.ChainID)),
			VerifyingContract: domain.VerifyingContract,
		},
		Message: apitypes.TypedDataMessage{"msg": rawQueryString},
	}
}

// signEIP712 signs rawQueryString per AsterDex's EIP-712 scheme and returns
// the "0x"-prefixed 65-byte (r,s,v) signature hex, with v normalized to 27/28
// (matching ethers.js's signTypedData output format).
func signEIP712(priv *ecdsa.PrivateKey, domain EIP712Domain, rawQueryString string) (string, error) {
	td := eip712TypedData(domain, rawQueryString)
	hash, _, err := apitypes.TypedDataAndHash(td)
	if err != nil {
		return "", fmt.Errorf("typed data hash: %w", err)
	}
	sig, err := geth.Sign(hash, priv)
	if err != nil {
		return "", fmt.Errorf("sign: %w", err)
	}
	if sig[64] < 27 {
		sig[64] += 27
	}
	return "0x" + hex.EncodeToString(sig), nil
}

// signParams appends nonce/user/signer to params (in that order, matching the
// official demo), signs the resulting raw query string, and returns the full
// ordered parameter list — including the trailing signature — ready for
// buildQueryString to turn into a request body/query string.
func signParams(params []kv, acct AccountConfig, priv *ecdsa.PrivateKey, domain EIP712Domain) ([]kv, error) {
	return signParamsWithNonce(params, acct, priv, domain, nextNonce())
}

// signParamsWithNonce is signParams with an explicit nonce, split out for
// deterministic known-answer testing against the official JS reference.
func signParamsWithNonce(params []kv, acct AccountConfig, priv *ecdsa.PrivateKey, domain EIP712Domain, nonce int64) ([]kv, error) {
	signed := make([]kv, 0, len(params)+4)
	signed = append(signed, params...)
	signed = append(signed,
		kv{"nonce", strconv.FormatInt(nonce, 10)},
		kv{"user", acct.UserAddress},
		kv{"signer", acct.SignerAddress},
	)

	sig, err := signEIP712(priv, domain, buildRawQueryString(signed))
	if err != nil {
		return nil, err
	}
	return append(signed, kv{"signature", sig}), nil
}

// keyFromHex derives an ECDSA private key from a hex string (with or without
// the "0x" prefix).
func keyFromHex(hexKey string) (*ecdsa.PrivateKey, error) {
	if hexKey == "" {
		return nil, fmt.Errorf("private key not set")
	}
	pk, err := geth.HexToECDSA(strings.TrimPrefix(hexKey, "0x"))
	if err != nil {
		return nil, fmt.Errorf("invalid private key: %w", err)
	}
	return pk, nil
}
