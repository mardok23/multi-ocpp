package main

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestParseLogLevel(t *testing.T) {
	tests := []struct {
		input string
		want  slog.Level
	}{
		{input: "", want: slog.LevelInfo},
		{input: "info", want: slog.LevelInfo},
		{input: "DEBUG", want: slog.LevelDebug},
		{input: "warn", want: slog.LevelWarn},
		{input: "warning", want: slog.LevelWarn},
		{input: "error", want: slog.LevelError},
	}
	for _, test := range tests {
		t.Run(test.input, func(t *testing.T) {
			got, err := parseLogLevel(test.input)
			if err != nil {
				t.Fatal(err)
			}
			if got != test.want {
				t.Fatalf("got level %v, want %v", got, test.want)
			}
		})
	}
	if _, err := parseLogLevel("verbose"); err == nil {
		t.Fatal("expected unsupported level error")
	}
}

func TestServerCommandsAreSerializedPerRoom(t *testing.T) {
	wallboxProxy, wallboxPeer := newTestWebSocketPair(t)
	defer wallboxProxy.Close()
	defer wallboxPeer.Close()

	upstreamOneProxy, upstreamOnePeer := newTestWebSocketPair(t)
	defer upstreamOneProxy.Close()
	defer upstreamOnePeer.Close()
	upstreamTwoProxy, upstreamTwoPeer := newTestWebSocketPair(t)
	defer upstreamTwoProxy.Close()
	defer upstreamTwoPeer.Close()

	room := &room{
		id:                  "CP-1",
		wallbox:             wallboxProxy,
		serverCallSlot:      make(chan struct{}, 1),
		pendingWallboxCalls: make(map[string]bool),
		pendingServerCalls:  make(map[string]*pendingServerCall),
		servers:             make(map[string]*serverConnection),
	}
	upstreamOne := &serverConnection{room: room, url: "upstream-one", conn: upstreamOneProxy}
	upstreamTwo := &serverConnection{room: room, url: "upstream-two", conn: upstreamTwoProxy}
	wallboxMessages := make(chan []byte, 2)
	go func() {
		for {
			_, data, err := wallboxPeer.ReadMessage()
			if err != nil {
				return
			}
			wallboxMessages <- data
		}
	}()

	type commandResult struct {
		upstream *serverConnection
		err      error
	}
	results := make(chan commandResult, 2)
	go func() {
		results <- commandResult{upstream: upstreamOne, err: upstreamOne.handleMessage(
			[]byte(`[2,"one-1","RemoteStartTransaction",{}]`),
		)}
	}()
	go func() {
		results <- commandResult{upstream: upstreamTwo, err: upstreamTwo.handleMessage(
			[]byte(`[2,"two-1","SetChargingProfile",{}]`),
		)}
	}()

	firstData := readTestFrame(t, wallboxMessages)
	firstID := testFrameID(t, firstData)

	select {
	case <-wallboxMessages:
		t.Fatal("received a second server command before the first completed")
	case <-time.After(50 * time.Millisecond):
	}

	room.routeMu.Lock()
	firstPending := room.pendingServerCalls[firstID]
	room.routeMu.Unlock()
	room.handleWallboxMessage(testCallResult(t, firstID))
	firstResponse := readTestMessage(t, upstreamPeerFor(firstPending.target, upstreamOne, upstreamOnePeer, upstreamTwoPeer))
	if got, want := testFrameID(t, firstResponse), firstPending.originalID; got != want {
		t.Fatalf("first response ID = %q, want %q", got, want)
	}

	secondData := readTestFrame(t, wallboxMessages)
	secondID := testFrameID(t, secondData)
	room.routeMu.Lock()
	secondPending := room.pendingServerCalls[secondID]
	room.routeMu.Unlock()
	room.handleWallboxMessage(testCallResult(t, secondID))

	secondResponse := readTestMessage(t, upstreamPeerFor(secondPending.target, upstreamOne, upstreamOnePeer, upstreamTwoPeer))
	if got, want := testFrameID(t, secondResponse), secondPending.originalID; got != want {
		t.Fatalf("second response ID = %q, want %q", got, want)
	}
	for range 2 {
		if result := <-results; result.err != nil {
			t.Fatal(result.err)
		}
	}
}

func newTestWebSocketPair(t *testing.T) (*websocket.Conn, *websocket.Conn) {
	t.Helper()
	accepted := make(chan *websocket.Conn, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		accepted <- conn
	}))
	t.Cleanup(server.Close)

	url := "ws" + strings.TrimPrefix(server.URL, "http")
	client, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case peer := <-accepted:
		return client, peer
	case <-time.After(time.Second):
		client.Close()
		t.Fatal("timed out waiting for WebSocket connection")
		return nil, nil
	}
}

func testFrameID(t *testing.T, data []byte) string {
	t.Helper()
	var frame []json.RawMessage
	if err := json.Unmarshal(data, &frame); err != nil {
		t.Fatal(err)
	}
	var id string
	if err := json.Unmarshal(frame[1], &id); err != nil {
		t.Fatal(err)
	}
	return id
}

func readTestFrame(t *testing.T, frames <-chan []byte) []byte {
	t.Helper()
	select {
	case frame := <-frames:
		return frame
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for OCPP frame")
		return nil
	}
}

func testCallResult(t *testing.T, id string) []byte {
	t.Helper()
	data, err := json.Marshal([]any{3, id, map[string]string{"status": "Accepted"}})
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func readTestMessage(t *testing.T, conn *websocket.Conn) []byte {
	t.Helper()
	conn.SetReadDeadline(time.Now().Add(time.Second))
	_, data, err := conn.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	conn.SetReadDeadline(time.Time{})
	return data
}

func upstreamPeerFor(upstream, one *serverConnection, onePeer, twoPeer *websocket.Conn) *websocket.Conn {
	if upstream == one {
		return onePeer
	}
	return twoPeer
}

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
