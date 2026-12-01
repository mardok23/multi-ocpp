package main

import (
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

// Config contiene le impostazioni generali dell'applicazione e la lista dei server OCPP da usare.
type Config struct {
	Listen    string     `json:"listen"`
	LogLevel  string     `json:"log_level"`
	Upstreams []Upstream `json:"upstreams"`
}

// Upstream descrive un Central System verso cui viene aperta una connessione WebSocket.
type Upstream struct {
	URL           string `json:"url"`
	Username      string `json:"username"`
	Password      string `json:"password"`
	TLSSkipVerify bool   `json:"tls_skip_verify"`
}

// server gestisce le configurazioni e raccoglie le stanze attive, una per Charge Point.
type server struct {
	config Config
	rooms  sync.Map
}

// room rappresenta una wallbox connessa e conserva lo stato condiviso necessario per instradare i messaggi.
type room struct {
	id                  string
	wallbox             *websocket.Conn
	writeMu             sync.Mutex
	routeMu             sync.Mutex
	serverMu            sync.Mutex
	serverCallSlot      chan struct{}
	pendingWallboxCalls map[string]bool               // CALL di tipo 2 già inviate dalla wallbox e in attesa di risposta.
	pendingServerCalls  map[string]*pendingServerCall // CALL dei Central System riscritte con un ID locale.
	servers             map[string]*serverConnection  // Connessioni verso tutti gli upstream configurati.
	nextCallID          atomic.Uint64                 // Contatore atomico per generare ID univoci delle CALL verso la wallbox.
}

// serverConnection mantiene la connessione WebSocket verso un singolo Central System.
type serverConnection struct {
	room    *room
	url     string
	config  Upstream
	writeMu sync.Mutex
	connMu  sync.Mutex
	conn    *websocket.Conn
	closed  chan struct{}
}

// pendingServerCall collega un ID riscritto verso la wallbox alla chiamata originale ricevuta da un upstream.
type pendingServerCall struct {
	target      *serverConnection
	originalID  string
	action      string
	slot        chan struct{}
	releaseOnce sync.Once
}

func (p *pendingServerCall) release() {
	p.releaseOnce.Do(func() {
		<-p.slot
	})
}

// main legge la configurazione, avvia il server HTTP e gestisce il ciclo principale del proxy.
func main() {
	configPath := flag.String("config", "config.json", "path to the JSON configuration")
	flag.Parse()

	config, err := loadConfig(*configPath)
	if err != nil {
		slog.Error("cannot load config", "error", err)
		os.Exit(1)
	}
	if err := configureLogging(config.LogLevel); err != nil {
		slog.Error("invalid log level", "error", err)
		os.Exit(1)
	}
	if len(config.Upstreams) == 0 {
		slog.Error("at least one upstream must be configured")
		os.Exit(1)
	}

	s := &server{config: config}
	mux := http.NewServeMux()
	mux.HandleFunc("/ocpp/", s.handleWallbox)

	slog.Info("multi-ocpp listening", "address", config.Listen, "log_level", config.LogLevel)
	if err := http.ListenAndServe(config.Listen, mux); err != nil {
		slog.Error("HTTP server stopped", "error", err)
		os.Exit(1)
	}
}

// loadConfig legge e decodifica il file JSON di configurazione.
func loadConfig(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	var config Config
	if err := json.Unmarshal(data, &config); err != nil {
		return Config{}, err
	}
	if config.Listen == "" {
		config.Listen = ":8887"
	}
	if config.LogLevel == "" {
		config.LogLevel = "info"
	}
	return config, nil
}

func configureLogging(value string) error {
	level, err := parseLogLevel(value)
	if err != nil {
		return err
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})))
	return nil
}

func parseLogLevel(value string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "", "info":
		return slog.LevelInfo, nil
	case "debug":
		return slog.LevelDebug, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("unsupported log level %q; use debug, info, warn, or error", value)
	}
}

func frameAction(frame []json.RawMessage) string {
	if len(frame) < 3 {
		return ""
	}
	var action string
	if err := json.Unmarshal(frame[2], &action); err != nil {
		return ""
	}
	return action
}

// expandChargePointURL sostituisce il segnaposto oppure aggiunge automaticamente
// l'identificativo alla fine del path, come richiesto dalla connessione OCPP.
func expandChargePointURL(template, chargePointID string) (string, error) {
	hadPlaceholder := strings.Contains(template, "{charge_point_id}")
	expanded := strings.ReplaceAll(template, "{charge_point_id}", chargePointID)

	u, err := url.Parse(expanded)
	if err != nil {
		return "", err
	}
	if u.Scheme != "ws" && u.Scheme != "wss" {
		return "", fmt.Errorf("unsupported WebSocket scheme %q", u.Scheme)
	}
	if u.Host == "" {
		return "", errors.New("WebSocket host is required")
	}

	if !hadPlaceholder {
		u.Path = strings.TrimRight(u.Path, "/") + "/" + chargePointID
		u.RawPath = strings.TrimRight(u.EscapedPath(), "/") + "/" + url.PathEscape(chargePointID)
	}

	return u.String(), nil
}

var upgrader = websocket.Upgrader{
	Subprotocols: []string{"ocpp1.6"},
	CheckOrigin:  func(_ *http.Request) bool { return true },
}

// handleWallbox accetta una connessione della wallbox e crea o riusa la stanza associata al Charge Point ID.
func (s *server) handleWallbox(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/ocpp/")
	id = strings.Trim(id, "/")
	if id == "" {
		http.Error(w, "charge point id is required", http.StatusNotFound)
		return
	}
	id, err := url.PathUnescape(id)
	if err != nil {
		http.Error(w, "invalid charge point id", http.StatusBadRequest)
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		slog.Warn("cannot upgrade wallbox connection", "charge_point_id", id, "error", err)
		return
	}

	value, _ := s.rooms.LoadOrStore(id, &room{
		id:                  id,
		wallbox:             conn,
		serverCallSlot:      make(chan struct{}, 1),
		pendingWallboxCalls: make(map[string]bool),
		pendingServerCalls:  make(map[string]*pendingServerCall),
		servers:             make(map[string]*serverConnection),
	})
	room := value.(*room)

	room.writeMu.Lock()
	previousWallbox := room.wallbox
	room.wallbox = conn
	room.writeMu.Unlock()
	if previousWallbox != nil && previousWallbox != conn {
		previousWallbox.Close()
		room.failPendingServerCalls("wallbox connection was replaced before the command completed")
	}

	slog.Info("wallbox connected", "charge_point_id", id)
	for _, upstream := range s.config.Upstreams {
		upstreamURL, err := expandChargePointURL(upstream.URL, id)
		if err != nil {
			slog.Error("invalid upstream URL", "url", upstream.URL, "error", err)
			continue
		}
		upstream.Username = strings.ReplaceAll(upstream.Username, "{charge_point_id}", id)
		upstream.Password = strings.ReplaceAll(upstream.Password, "{charge_point_id}", id)
		if upstream.TLSSkipVerify {
			slog.Warn("TLS certificate verification is disabled for upstream; connection is vulnerable to man-in-the-middle attacks", "upstream", upstreamURL)
		}
		sc := &serverConnection{
			room:   room,
			url:    upstreamURL,
			config: upstream,
			closed: make(chan struct{}),
		}
		room.serverMu.Lock()
		_, alreadyConnected := room.servers[upstreamURL]
		if alreadyConnected {
			room.serverMu.Unlock()
			continue
		}
		room.servers[upstreamURL] = sc
		room.serverMu.Unlock()
		go sc.run()
	}

	defer func() {
		conn.Close()
		room.writeMu.Lock()
		wasConnected := false
		if room.wallbox == conn {
			room.wallbox = nil
			s.rooms.Delete(id)
			wasConnected = true
		}
		room.writeMu.Unlock()
		if wasConnected {
			room.failPendingServerCalls("wallbox disconnected before the command completed")
		}
	}()

	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			slog.Info("wallbox disconnected", "charge_point_id", id, "error", err)
			return
		}
		if err := room.handleWallboxMessage(data); err != nil {
			slog.Warn("wallbox sent invalid OCPP message", "charge_point_id", id, "error", err)
		}
	}
}

// handleWallboxMessage interpreta un frame OCPP proveniente dalla wallbox e ne instrada la semantica.
func (r *room) handleWallboxMessage(data []byte) error {
	// OCPP usa array JSON: [messageTypeId, uniqueId, action/payload...].
	var frame []json.RawMessage
	if err := json.Unmarshal(data, &frame); err != nil {
		return err
	}
	if len(frame) < 3 {
		return errors.New("invalid OCPP frame")
	}
	var messageType int
	if err := json.Unmarshal(frame[0], &messageType); err != nil {
		return err
	}
	var messageID string
	if err := json.Unmarshal(frame[1], &messageID); err != nil {
		return err
	}

	switch messageType {
	case 2:
		// CALL: registra l'ID della wallbox e replica lo stesso frame verso tutti gli upstream.
		action := frameAction(frame)
		r.routeMu.Lock()
		r.pendingWallboxCalls[messageID] = true
		r.routeMu.Unlock()
		slog.Debug("received OCPP CALL from wallbox",
			"charge_point_id", r.id,
			"action", action,
			"message_id", messageID,
		)
		r.broadcastToServers(data)
	case 3, 4:
		// CALLRESULT/CALLERROR: ripristina l'ID della chiamata ricevuta dal Central System.
		r.routeMu.Lock()
		pending := r.pendingServerCalls[messageID]
		delete(r.pendingServerCalls, messageID)
		r.routeMu.Unlock()
		if pending == nil {
			slog.Warn("received response from wallbox for unknown OCPP call",
				"charge_point_id", r.id,
				"message_id", messageID,
				"message_type", messageType,
			)
			return fmt.Errorf("response for unknown message id %q", messageID)
		}
		slog.Debug("received OCPP response from wallbox",
			"charge_point_id", r.id,
			"action", pending.action,
			"message_id", messageID,
			"message_type", messageType,
			"upstream", pending.target.url,
		)
		defer pending.release()
		var frame []json.RawMessage
		if err := json.Unmarshal(data, &frame); err != nil {
			return err
		}
		frame[1], _ = json.Marshal(pending.originalID)
		outData, err := json.Marshal(frame)
		if err != nil {
			return err
		}
		if err := pending.target.write(outData); err != nil {
			slog.Error("cannot forward wallbox response to upstream",
				"charge_point_id", r.id,
				"upstream", pending.target.url,
				"action", pending.action,
				"error", err,
			)
			return err
		}
	default:
		return fmt.Errorf("unsupported message type %d", messageType)
	}
	return nil
}

func (r *room) failPendingServerCalls(description string) {
	r.routeMu.Lock()
	pendingCalls := r.pendingServerCalls
	r.pendingServerCalls = make(map[string]*pendingServerCall)
	r.routeMu.Unlock()

	for _, pending := range pendingCalls {
		slog.Warn("failing pending OCPP command",
			"charge_point_id", r.id,
			"upstream", pending.target.url,
			"action", pending.action,
			"message_id", pending.originalID,
			"reason", description,
		)
		if err := pending.target.writeCallError(
			pending.originalID,
			"InternalError",
			description,
		); err != nil {
			slog.Error("cannot report failed command to upstream", "upstream", pending.target.url, "error", err)
		}
		pending.release()
	}
}

// broadcastToServers inoltra una CALL della wallbox a tutte le connessioni upstream attualmente disponibili.
func (r *room) broadcastToServers(data []byte) {
	r.serverMu.Lock()
	servers := make([]*serverConnection, 0, len(r.servers))
	for _, sc := range r.servers {
		servers = append(servers, sc)
	}
	r.serverMu.Unlock()
	for _, sc := range servers {
		if err := sc.write(data); err != nil {
			slog.Error("cannot forward wallbox OCPP CALL to upstream", "charge_point_id", r.id, "upstream", sc.url, "error", err)
		}
	}
}

// writeWallbox invia dati alla wallbox serializzando l'accesso alla connessione WebSocket.
func (r *room) writeWallbox(data []byte) error {
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	if r.wallbox == nil {
		return errors.New("wallbox is not connected")
	}
	return r.wallbox.WriteMessage(websocket.TextMessage, data)
}

// run mantiene aperta la connessione verso un Central System e la riconnette con backoff in caso di errore.
func (sc *serverConnection) run() {
	for {
		conn, _, err := sc.dial()
		if err != nil {
			slog.Warn("upstream connection unavailable; retrying",
				"upstream", sc.url,
				"charge_point_id", sc.room.id,
				"retry_in", 5*time.Second,
				"error", err,
			)
			time.Sleep(5 * time.Second)
			continue
		}

		sc.connMu.Lock()
		sc.conn = conn
		sc.connMu.Unlock()
		slog.Info("upstream connected", "upstream", sc.url, "charge_point_id", sc.room.id)

		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				slog.Warn("upstream disconnected; reconnecting",
					"upstream", sc.url,
					"charge_point_id", sc.room.id,
					"error", err,
				)
				break
			}
			if err := sc.handleMessage(data); err != nil {
				slog.Warn("upstream sent invalid OCPP message", "upstream", sc.url, "error", err)
			}
		}

		sc.connMu.Lock()
		sc.conn = nil
		sc.connMu.Unlock()
		conn.Close()
		time.Sleep(5 * time.Second)
	}
}

// dial apre il WebSocket dell'upstream negoziando esplicitamente il sottoprotocollo OCPP 1.6.
func (sc *serverConnection) dial() (*websocket.Conn, *http.Response, error) {
	header := http.Header{}
	if sc.config.Username != "" || sc.config.Password != "" {
		credentials := base64.StdEncoding.EncodeToString(
			[]byte(sc.config.Username + ":" + sc.config.Password),
		)
		header.Set("Authorization", "Basic "+credentials)
	}
	dialer := *websocket.DefaultDialer
	dialer.Subprotocols = []string{"ocpp1.6"}
	if sc.config.TLSSkipVerify {
		dialer.TLSClientConfig = &tls.Config{
			// This is an explicit per-upstream opt-out, intended only for servers with broken certificates.
			InsecureSkipVerify: true,
		}
	}
	return dialer.Dial(sc.url, header)
}

// write invia un frame all'upstream senza permettere scritture WebSocket concorrenti.
func (sc *serverConnection) write(data []byte) error {
	sc.connMu.Lock()
	conn := sc.conn
	sc.connMu.Unlock()
	if conn == nil {
		return errors.New("upstream is not connected")
	}
	sc.writeMu.Lock()
	defer sc.writeMu.Unlock()
	return conn.WriteMessage(websocket.TextMessage, data)
}

func (sc *serverConnection) writeCallError(messageID, code, description string) error {
	frame, err := json.Marshal([]any{4, messageID, code, description, map[string]any{}})
	if err != nil {
		return err
	}
	return sc.write(frame)
}

// handleMessage interpreta i frame ricevuti da un Central System.
// Una CALL viene riscritta con un nuovo ID prima di essere mostrata alla wallbox, mentre risposte e errori vengono rinviati alla sorgente appropriata.
func (sc *serverConnection) handleMessage(data []byte) error {
	// Valida la struttura base prima di usare i campi del frame.
	var frame []json.RawMessage
	if err := json.Unmarshal(data, &frame); err != nil {
		return err
	}
	if len(frame) < 3 {
		return errors.New("invalid OCPP frame")
	}
	var messageType int
	if err := json.Unmarshal(frame[0], &messageType); err != nil {
		return err
	}
	var messageID string
	if err := json.Unmarshal(frame[1], &messageID); err != nil {
		return err
	}

	switch messageType {
	case 2:
		action := frameAction(frame)
		slog.Debug("received OCPP CALL from upstream",
			"charge_point_id", sc.room.id,
			"upstream", sc.url,
			"action", action,
			"message_id", messageID,
		)

		// Mantiene una sola CALL dei Central System in attesa sulla wallbox.
		sc.room.serverCallSlot <- struct{}{}

		// Genera un ID locale: evita collisioni fra chiamate provenienti da server diversi.
		outID := fmt.Sprintf("m%d", sc.room.nextCallID.Add(1))
		frame[1], _ = json.Marshal(outID)
		outData, err := json.Marshal(frame)
		if err != nil {
			<-sc.room.serverCallSlot
			return err
		}
		pending := &pendingServerCall{
			target:     sc,
			originalID: messageID,
			action:     action,
			slot:       sc.room.serverCallSlot,
		}
		sc.room.routeMu.Lock()
		sc.room.pendingServerCalls[outID] = pending
		sc.room.routeMu.Unlock()
		slog.Debug("forwarding OCPP CALL to wallbox",
			"charge_point_id", sc.room.id,
			"upstream", sc.url,
			"action", action,
			"upstream_message_id", messageID,
			"proxy_message_id", outID,
		)
		if err := sc.room.writeWallbox(outData); err != nil {
			sc.room.routeMu.Lock()
			delete(sc.room.pendingServerCalls, outID)
			sc.room.routeMu.Unlock()
			pending.release()
			slog.Error("cannot forward OCPP CALL to wallbox",
				"charge_point_id", sc.room.id,
				"upstream", sc.url,
				"action", action,
				"message_id", messageID,
				"error", err,
			)
			if callErr := sc.writeCallError(messageID, "InternalError", "could not forward command to the Charge Point"); callErr != nil {
				return fmt.Errorf("forwarding command failed (%v) and reporting CALLERROR failed: %w", err, callErr)
			}
		}
	case 3, 4:
		// Una risposta proveniente da un upstream viene usata solo se corrisponde a una CALL ancora attesa.
		sc.room.routeMu.Lock()
		if sc.room.pendingWallboxCalls[messageID] {
			delete(sc.room.pendingWallboxCalls, messageID)
			sc.room.routeMu.Unlock()
			slog.Debug("received OCPP response to wallbox CALL",
				"charge_point_id", sc.room.id,
				"upstream", sc.url,
				"message_id", messageID,
				"message_type", messageType,
			)
			return sc.room.writeWallbox(data)
		}
		sc.room.routeMu.Unlock()
		slog.Warn("received response from upstream for unknown wallbox CALL",
			"charge_point_id", sc.room.id,
			"upstream", sc.url,
			"message_id", messageID,
			"message_type", messageType,
		)
		return fmt.Errorf("response for unknown wallbox message id %q", messageID)
	default:
		return fmt.Errorf("unsupported message type %d", messageType)
	}
	return nil
}
