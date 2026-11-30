package main

import (
	"encoding/json"
	"testing"
)

func TestUpstreamTLSSkipVerifyConfig(t *testing.T) {
	var upstream Upstream
	if err := json.Unmarshal([]byte(`{"url":"wss://example.test","tls_skip_verify":true}`), &upstream); err != nil {
		t.Fatal(err)
	}
	if !upstream.TLSSkipVerify {
		t.Fatal("expected tls_skip_verify to be enabled")
	}

	upstream = Upstream{}
	if err := json.Unmarshal([]byte(`{"url":"wss://example.test"}`), &upstream); err != nil {
		t.Fatal(err)
	}
	if upstream.TLSSkipVerify {
		t.Fatal("expected tls_skip_verify to default to false")
	}
}

func TestExpandChargePointURLAppendsIdentity(t *testing.T) {
	got, err := expandChargePointURL("ws://192.168.1.15:9000", "SN102522605080250")
	if err != nil {
		t.Fatal(err)
	}
	want := "ws://192.168.1.15:9000/SN102522605080250"
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestExpandChargePointURLReplacesPlaceholder(t *testing.T) {
	got, err := expandChargePointURL(
		"wss://ocpp16.evchargo.com:33033/{charge_point_id}",
		"SN102522605080250",
	)
	if err != nil {
		t.Fatal(err)
	}
	want := "wss://ocpp16.evchargo.com:33033/SN102522605080250"
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestExpandChargePointURLPreservesQuery(t *testing.T) {
	got, err := expandChargePointURL("ws://example.test/ocpp?tenant=home", "CP-1")
	if err != nil {
		t.Fatal(err)
	}
	want := "ws://example.test/ocpp/CP-1?tenant=home"
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestExpandChargePointURLRejectsUnsupportedScheme(t *testing.T) {
	if _, err := expandChargePointURL("http://example.test", "CP-1"); err == nil {
		t.Fatal("expected an unsupported scheme error")
	}
}
