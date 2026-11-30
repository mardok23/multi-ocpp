package main

import (
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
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
	target     *serverConnection
	originalID string
}

// main legge la configurazione, avvia il server HTTP e gestisce il ciclo principale del proxy.
func main() {
	configPath := flag.String("config", "config.json", "path to the JSON configuration")
	flag.Parse()

	config, err := loadConfig(*configPath)
	if err != nil {
		log.Fatalf("cannot load config: %v", err)
	}
	if len(config.Upstreams) == 0 {
		log.Fatal("at least one upstream must be configured")
	}

	s := &server{config: config}
	mux := http.NewServeMux()
	mux.HandleFunc("/ocpp/", s.handleWallbox)

	log.Printf("multi-ocpp listening on %s", config.Listen)
	if err := http.ListenAndServe(config.Listen, mux); err != nil {
		log.Fatal(err)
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
	return config, nil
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
		log.Printf("cannot upgrade wallbox %q: %v", id, err)
		return
	}

	value, _ := s.rooms.LoadOrStore(id, &room{
		id:                  id,
		wallbox:             conn,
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
	}

	log.Printf("wallbox %q connected", id)
	for _, upstream := range s.config.Upstreams {
		upstreamURL, err := expandChargePointURL(upstream.URL, id)
		if err != nil {
			log.Printf("invalid upstream URL %q: %v", upstream.URL, err)
			continue
		}
		upstream.Username = strings.ReplaceAll(upstream.Username, "{charge_point_id}", id)
		upstream.Password = strings.ReplaceAll(upstream.Password, "{charge_point_id}", id)
		if upstream.TLSSkipVerify {
			log.Printf("WARNING: TLS certificate verification is disabled for upstream %q; the connection is vulnerable to man-in-the-middle attacks", upstreamURL)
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
		if room.wallbox == conn {
			room.wallbox = nil
			s.rooms.Delete(id)
		}
		room.writeMu.Unlock()
	}()

	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			log.Printf("wallbox %q disconnected: %v", id, err)
			return
		}
		if err := room.handleWallboxMessage(data); err != nil {
			log.Printf("wallbox %q sent invalid message: %v", id, err)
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
		r.routeMu.Lock()
		r.pendingWallboxCalls[messageID] = true
		r.routeMu.Unlock()
		r.broadcastToServers(data)
	case 3, 4:
		// CALLRESULT/CALLERROR: ripristina l'ID della chiamata ricevuta dal Central System.
		r.routeMu.Lock()
		pending := r.pendingServerCalls[messageID]
		delete(r.pendingServerCalls, messageID)
		r.routeMu.Unlock()
		if pending == nil {
			return fmt.Errorf("response for unknown message id %q", messageID)
		}
		var frame []json.RawMessage
		if err := json.Unmarshal(data, &frame); err != nil {
			return err
		}
		frame[1], _ = json.Marshal(pending.originalID)
		outData, err := json.Marshal(frame)
		if err != nil {
			return err
		}
		pending.target.write(outData)
	default:
		return fmt.Errorf("unsupported message type %d", messageType)
	}
	return nil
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
			log.Printf("cannot send OCPP call to upstream %q: %v", sc.url, err)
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
			log.Printf("upstream %q for wallbox %q unavailable: %v", sc.url, sc.room.id, err)
			time.Sleep(5 * time.Second)
			continue
		}

		sc.connMu.Lock()
		sc.conn = conn
		sc.connMu.Unlock()
		log.Printf("wallbox %q connected to upstream %q", sc.room.id, sc.url)

		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				log.Printf("upstream %q disconnected for wallbox %q: %v", sc.url, sc.room.id, err)
				break
			}
			if err := sc.handleMessage(data); err != nil {
				log.Printf("upstream %q sent invalid message: %v", sc.url, err)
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
		// Genera un ID locale: evita collisioni fra chiamate provenienti da server diversi.
		outID := fmt.Sprintf("m%d", sc.room.nextCallID.Add(1))
		frame[1], _ = json.Marshal(outID)
		outData, err := json.Marshal(frame)
		if err != nil {
			return err
		}
		sc.room.routeMu.Lock()
		sc.room.pendingServerCalls[outID] = &pendingServerCall{
			target:     sc,
			originalID: messageID,
		}
		sc.room.routeMu.Unlock()
		if err := sc.room.writeWallbox(outData); err != nil {
			sc.room.routeMu.Lock()
			delete(sc.room.pendingServerCalls, outID)
			sc.room.routeMu.Unlock()
			return err
		}
	case 3, 4:
		// Una risposta proveniente da un upstream viene usata solo se corrisponde a una CALL ancora attesa.
		sc.room.routeMu.Lock()
		if sc.room.pendingWallboxCalls[messageID] {
			delete(sc.room.pendingWallboxCalls, messageID)
			sc.room.routeMu.Unlock()
			return sc.room.writeWallbox(data)
		}
		sc.room.routeMu.Unlock()
		return fmt.Errorf("response for unknown wallbox message id %q", messageID)
	default:
		return fmt.Errorf("unsupported message type %d", messageType)
	}
	return nil
}
