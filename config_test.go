package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadConfigDefaults(t *testing.T) {
	cfg, err := loadConfig(filepath.Join(t.TempDir(), "does-not-exist.yml"))
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}
	if cfg.Venue != "aster" {
		t.Errorf("Venue = %q, want %q", cfg.Venue, "aster")
	}
	if cfg.AsterRestURL == "" || cfg.AsterWSURL == "" {
		t.Error("expected non-empty default REST/WS URLs")
	}
	if len(cfg.Symbols) != 1 || cfg.Symbols[0].Symbol != "BTC-USDT" {
		t.Errorf("Symbols = %+v, want one BTC-USDT entry", cfg.Symbols)
	}
	if cfg.EIP712Domain.Name != "AsterSignTransaction" {
		t.Errorf("EIP712Domain.Name = %q, want %q", cfg.EIP712Domain.Name, "AsterSignTransaction")
	}
	if cfg.EIP712Domain.ChainID != 714 {
		t.Errorf("EIP712Domain.ChainID = %d, want 714 (testnet default)", cfg.EIP712Domain.ChainID)
	}
}

func TestLoadConfigFromFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "aster.yml")
	yml := `
venue: aster
symbols:
    - aster_symbol: ETHUSDT
      symbol: ETH-USDT
eip712_domain:
    name: AsterSignTransaction
    version: "1"
    chain_id: 1666
    verifying_contract: "0x0000000000000000000000000000000000000000"
user_address: "0xUSER"
signer_address: "0xSIGNER"
private_key_hex: "0xPRIVATE"
`
	if err := os.WriteFile(path, []byte(yml), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg, err := loadConfig(path)
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}
	if len(cfg.Symbols) != 1 || cfg.Symbols[0].AsterSymbol != "ETHUSDT" {
		t.Errorf("Symbols = %+v, want one ETHUSDT entry", cfg.Symbols)
	}
	if cfg.EIP712Domain.ChainID != 1666 {
		t.Errorf("EIP712Domain.ChainID = %d, want 1666", cfg.EIP712Domain.ChainID)
	}
	if cfg.UserAddress != "0xUSER" || cfg.SignerAddress != "0xSIGNER" || cfg.PrivateKeyHex != "0xPRIVATE" {
		t.Errorf("single-account shorthand not loaded: %+v", cfg)
	}
}

func TestLoadConfigEnvOverride(t *testing.T) {
	t.Setenv("ASTER_PRIVATE_KEY", "0xFROM_ENV")

	dir := t.TempDir()
	path := filepath.Join(dir, "aster.yml")
	yml := `
private_key_hex: "0xFROM_FILE"
`
	if err := os.WriteFile(path, []byte(yml), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg, err := loadConfig(path)
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}
	if cfg.PrivateKeyHex != "0xFROM_ENV" {
		t.Errorf("PrivateKeyHex = %q, want env override %q", cfg.PrivateKeyHex, "0xFROM_ENV")
	}
}

func TestLoadConfigEnvOverridePropagatesToSingleAccount(t *testing.T) {
	t.Setenv("ASTER_PRIVATE_KEY", "0xFROM_ENV")

	dir := t.TempDir()
	path := filepath.Join(dir, "aster.yml")
	yml := `
accounts:
    - account_id: "a1"
      user_address: "0xUSER"
      signer_address: "0xSIGNER"
      private_key_hex: "0xFROM_FILE"
`
	if err := os.WriteFile(path, []byte(yml), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg, err := loadConfig(path)
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}
	if cfg.Accounts[0].PrivateKeyHex != "0xFROM_ENV" {
		t.Errorf("Accounts[0].PrivateKeyHex = %q, want env override %q", cfg.Accounts[0].PrivateKeyHex, "0xFROM_ENV")
	}
}

func TestResolvedAccountsSingleShorthand(t *testing.T) {
	cfg := &Config{
		UserAddress:   "0xUSER",
		SignerAddress: "0xSIGNER",
		PrivateKeyHex: "0xKEY",
	}
	accts := cfg.resolvedAccounts()
	if len(accts) != 1 {
		t.Fatalf("resolvedAccounts() len = %d, want 1", len(accts))
	}
	if accts[0].UserAddress != "0xUSER" || accts[0].SignerAddress != "0xSIGNER" || accts[0].PrivateKeyHex != "0xKEY" {
		t.Errorf("resolvedAccounts()[0] = %+v, want shorthand fields wrapped", accts[0])
	}
}

func TestResolvedAccountsMulti(t *testing.T) {
	cfg := &Config{
		// Shorthand fields set but should be ignored once Accounts is non-empty.
		UserAddress: "0xSHOULD_NOT_BE_USED",
		Accounts: []AccountConfig{
			{AccountID: "a1", UserAddress: "0xA1"},
			{AccountID: "a2", UserAddress: "0xA2"},
		},
	}
	accts := cfg.resolvedAccounts()
	if len(accts) != 2 {
		t.Fatalf("resolvedAccounts() len = %d, want 2", len(accts))
	}
	if accts[0].AccountID != "a1" || accts[1].AccountID != "a2" {
		t.Errorf("resolvedAccounts() = %+v, want a1 then a2", accts)
	}
}

func TestSymbolByQuantbook(t *testing.T) {
	cfg := &Config{
		Symbols: []SymbolConfig{
			{AsterSymbol: "BTCUSDT", Symbol: "BTC-USDT"},
			{AsterSymbol: "ETHUSDT", Symbol: "ETH-USDT"},
		},
	}
	sc, ok := cfg.symbolByQuantbook("ETH-USDT")
	if !ok {
		t.Fatal("symbolByQuantbook(ETH-USDT) not found")
	}
	if sc.AsterSymbol != "ETHUSDT" {
		t.Errorf("AsterSymbol = %q, want %q", sc.AsterSymbol, "ETHUSDT")
	}
	if _, ok := cfg.symbolByQuantbook("DOES-NOT-EXIST"); ok {
		t.Error("symbolByQuantbook(DOES-NOT-EXIST) should not be found")
	}
}
