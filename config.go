package main

import (
	"log"
	"os"
	"path/filepath"

)

// SymbolConfig maps an AsterDex Futures V3 symbol to the Quantbook protocol symbol.
type SymbolConfig struct {
	AsterSymbol string `yaml:"aster_symbol"` // Aster API symbol, e.g. "BTCUSDT"
	Symbol      string `yaml:"symbol"`       // Quantbook topic symbol, e.g. "BTC-USDT"
}

// AccountConfig holds credentials for one Aster "Agent" API wallet.
// See https://www.asterdex.com/en/api-wallet to register one.
type AccountConfig struct {
	AccountID     string `yaml:"account_id,omitempty"`
	UserAddress   string `yaml:"user_address,omitempty"`    // main account wallet address ("user")
	SignerAddress string `yaml:"signer_address,omitempty"`  // API wallet address ("signer")
	PrivateKeyHex string `yaml:"private_key_hex,omitempty"` // API wallet private key (signs requests)
}

// EIP712Domain configures the typed-data domain used to EIP-712 sign Aster
// Futures V3 requests. Must match the environment (mainnet/testnet) exactly
// or signature verification fails server-side.
type EIP712Domain struct {
	Name              string `yaml:"name"`
	Version           string `yaml:"version"`
	ChainID           int64  `yaml:"chain_id"`
	VerifyingContract string `yaml:"verifying_contract"`
}

// Config drives the aster service.
type Config struct {
	AsterRestURL string `yaml:"aster_rest_url"`
	AsterWSURL   string `yaml:"aster_ws_url"`
	// Name is this service's globally-unique identity — must match its
	// services/<name> directory name. Sent as X-Service-Name on the GET /ws
	// dial. Falls back to the process's working-directory basename when
	// absent (see loadConfig).
	Name string `yaml:"name,omitempty"`
	// Venue is optional and falls back to Name when empty.
	Venue        string         `yaml:"venue,omitempty"`
	Symbols      []SymbolConfig `yaml:"symbols"`
	EIP712Domain EIP712Domain   `yaml:"eip712_domain"`

	// BookDepth is the requested partial-depth stream size per side. AsterDex
	// only allows 5, 10, or 20 — bookDepthLevel() clamps to the nearest valid
	// value.
	BookDepth int `yaml:"book_depth"`

	SlippagePct float64 `yaml:"slippage_pct"`
	QuantbookWSURL  string  `yaml:"quantbook_ws_url"`
	// QuantbookAPIKey authenticates the GET /ws dial when the Quantbook server has
	// MASTER_PASSWORD set. Generate one via the Explorer "API Keys" panel.
	// Overridden by the QUANTBOOK_API_KEY env var if set.
	QuantbookAPIKey     string `yaml:"quantbook_api_key,omitempty"`
	ReconnectBaseMs int    `yaml:"reconnect_base_ms"`
	ReconnectMaxMs  int    `yaml:"reconnect_max_ms"`

	// Accounts lists per-account credentials.
	// When set, the top-level UserAddress/SignerAddress/PrivateKeyHex fields are ignored.
	Accounts []AccountConfig `yaml:"accounts,omitempty"`

	// Single-account shorthand — used when Accounts is empty.
	// PrivateKeyHex is overridden by ASTER_PRIVATE_KEY env if set.
	UserAddress   string `yaml:"user_address,omitempty"`
	SignerAddress string `yaml:"signer_address,omitempty"`
	PrivateKeyHex string `yaml:"private_key_hex,omitempty"`

	// AccountTTLSeconds overrides, for this service only, how long durable
	// account snapshots are kept. 0 (the default) uses the Quantbook server's
	// account_ttl_seconds. Account snapshots are written on the periodic
	// durable tick only — see publishAccount.
	AccountTTLSeconds int `yaml:"account_ttl_seconds,omitempty"`

	// AutoStart controls whether the supervisor brings this service back up
	// on Quantbook server boot when its last desired state was "running".
	// Defaults to true; set false to opt out.
	AutoStart bool `yaml:"auto_start"`
}

// resolvedAccounts returns the effective account list. When Accounts is set it
// is returned as-is. Otherwise the top-level shorthand fields are wrapped in a
// single account.
func (cfg *Config) resolvedAccounts() []AccountConfig {
	if len(cfg.Accounts) > 0 {
		return cfg.Accounts
	}
	return []AccountConfig{{
		UserAddress:   cfg.UserAddress,
		SignerAddress: cfg.SignerAddress,
		PrivateKeyHex: cfg.PrivateKeyHex,
	}}
}

// symbolByQuantbook looks up a SymbolConfig by Quantbook symbol.
func (cfg *Config) symbolByQuantbook(symbol string) (*SymbolConfig, bool) {
	for i := range cfg.Symbols {
		if cfg.Symbols[i].Symbol == symbol {
			return &cfg.Symbols[i], true
		}
	}
	return nil, false
}

const defaultConfigPath = "services/aster/config.yml"

func defaults() *Config {
	return &Config{
		// Both testnet URLs verified live in phase 3: REST exchangeInfo returns
		// real symbol data, WS upgrades and streams live bookTicker frames.
		AsterRestURL: "https://fapi.asterdex-testnet.com",
		AsterWSURL:   "wss://fstream.asterdex-testnet.com",
		Name:         "aster",
		Symbols:      []SymbolConfig{{AsterSymbol: "BTCUSDT", Symbol: "BTC-USDT"}},
		EIP712Domain: EIP712Domain{
			Name:              "AsterSignTransaction",
			Version:           "1",
			ChainID:           714, // testnet; 1666 = mainnet
			VerifyingContract: "0x0000000000000000000000000000000000000000",
		},
		BookDepth:         20,
		SlippagePct:       3.0,
		QuantbookWSURL:        "ws://localhost:8080/ws",
		ReconnectBaseMs:   500,
		ReconnectMaxMs:    30000,
			AutoStart:         true,
	}
}

func loadConfig(path string) (*Config, error) {
	cfg := defaults()
	f, err := os.Open(path)
	if err == nil {
		defer f.Close()
		if err := DecodeReader(f, cfg); err != nil {
			return nil, err
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	applyIdentityFallback(cfg)
	// Env overrides file for private key (single-account shorthand only).
	if v := os.Getenv("ASTER_PRIVATE_KEY"); v != "" {
		cfg.PrivateKeyHex = v
		if len(cfg.Accounts) == 1 {
			cfg.Accounts[0].PrivateKeyHex = v
		}
	}
	if v := os.Getenv("QUANTBOOK_API_KEY"); v != "" {
		cfg.QuantbookAPIKey = v
	}
	return cfg, nil
}

// applyIdentityFallback fills in Name/Venue when config.yml (or defaults())
// left them unset. Name never hard-fails on a missing name: — the server-
// side enforcement backstop is ConnectionPolicy rejecting an unknown/over-
// limit dial, not the connector refusing to start.
func applyIdentityFallback(cfg *Config) {
	if cfg.Name == "" {
		if wd, err := os.Getwd(); err == nil {
			cfg.Name = filepath.Base(wd)
		}
		log.Printf("config: no `name:` set; falling back to %q (working directory) — set `name: %s` in config.yml", cfg.Name, cfg.Name)
	}
	if cfg.Venue == "" {
		cfg.Venue = cfg.Name
	}
}
