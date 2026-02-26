package main

import (
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"log"
	"net/http"
	"strings"
	"sync"
)

type BenchHandler struct {
	mu      sync.Mutex
	engine  *BenchEngine
	clients []chan BenchProgress
}

func NewBenchHandler() *BenchHandler {
	return &BenchHandler{}
}

func (h *BenchHandler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/api/bench/start", h.handleStart)
	mux.HandleFunc("/api/bench/stop", h.handleStop)
	mux.HandleFunc("/api/bench/status", h.handleStatus)
	mux.HandleFunc("/api/bench/ws", h.handleWebSocket)
}

func (h *BenchHandler) handleStart(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	h.mu.Lock()
	if h.engine != nil && h.engine.running.Load() {
		h.mu.Unlock()
		writeJSON(w, http.StatusConflict, map[string]string{"error": "Benchmark already running"})
		return
	}

	var config BenchConfig
	if err := json.NewDecoder(r.Body).Decode(&config); err != nil {
		h.mu.Unlock()
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Invalid config: " + err.Error()})
		return
	}

	// Validate config
	if config.URL == "" {
		h.mu.Unlock()
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "URL is required"})
		return
	}
	if config.Concurrency <= 0 {
		config.Concurrency = 1
	}
	if config.Duration <= 0 {
		config.Duration = 30
	}
	if config.Model == "" {
		config.Model = "gpt-3.5-turbo"
	}
	h.engine = NewBenchEngine(config, func(p BenchProgress) {
		h.broadcast(p)
	})
	h.mu.Unlock()

	h.engine.Start()
	log.Printf("[Bench] Started: url=%s model=%s concurrency=%d duration=%ds streaming=%v rps=%d",
		config.URL, config.Model, config.Concurrency, config.Duration, config.Streaming, config.RPS)

	writeJSON(w, http.StatusOK, map[string]string{"status": "started"})
}

func (h *BenchHandler) handleStop(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	h.mu.Lock()
	engine := h.engine
	h.mu.Unlock()

	if engine == nil {
		writeJSON(w, http.StatusOK, map[string]string{"status": "not running"})
		return
	}

	engine.Stop()
	log.Printf("[Bench] Stopped by user")
	writeJSON(w, http.StatusOK, map[string]string{"status": "stopped"})
}

func (h *BenchHandler) handleStatus(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	engine := h.engine
	h.mu.Unlock()

	if engine == nil || !engine.running.Load() {
		writeJSON(w, http.StatusOK, map[string]interface{}{"running": false})
		return
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{"running": true})
}

func (h *BenchHandler) broadcast(p BenchProgress) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, ch := range h.clients {
		select {
		case ch <- p:
		default:
			// skip slow client
		}
	}
}

func (h *BenchHandler) addClient() chan BenchProgress {
	h.mu.Lock()
	defer h.mu.Unlock()
	ch := make(chan BenchProgress, 16)
	h.clients = append(h.clients, ch)
	return ch
}

func (h *BenchHandler) removeClient(ch chan BenchProgress) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for i, c := range h.clients {
		if c == ch {
			h.clients = append(h.clients[:i], h.clients[i+1:]...)
			break
		}
	}
	close(ch)
}

// handleWebSocket implements a minimal WebSocket upgrade (RFC 6455)
func (h *BenchHandler) handleWebSocket(w http.ResponseWriter, r *http.Request) {
	// WebSocket handshake
	if !strings.Contains(strings.ToLower(r.Header.Get("Upgrade")), "websocket") {
		http.Error(w, "Expected WebSocket", http.StatusBadRequest)
		return
	}

	key := r.Header.Get("Sec-WebSocket-Key")
	if key == "" {
		http.Error(w, "Missing Sec-WebSocket-Key", http.StatusBadRequest)
		return
	}

	acceptKey := computeAcceptKey(key)

	hj, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "WebSocket not supported", http.StatusInternalServerError)
		return
	}

	conn, bufrw, err := hj.Hijack()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer conn.Close()

	// Send upgrade response
	response := "HTTP/1.1 101 Switching Protocols\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Accept: " + acceptKey + "\r\n\r\n"
	bufrw.Write([]byte(response))
	bufrw.Flush()

	ch := h.addClient()
	defer h.removeClient(ch)

	// Read goroutine to detect close
	done := make(chan struct{})
	go func() {
		defer close(done)
		buf := make([]byte, 512)
		for {
			_, err := conn.Read(buf)
			if err != nil {
				return
			}
		}
	}()

	for {
		select {
		case progress, ok := <-ch:
			if !ok {
				return
			}
			data, _ := json.Marshal(progress)
			if err := writeWSFrame(conn, data); err != nil {
				return
			}
		case <-done:
			return
		}
	}
}

func computeAcceptKey(key string) string {
	const websocketGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
	h := sha1.New()
	h.Write([]byte(key + websocketGUID))
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

func writeWSFrame(conn interface{ Write([]byte) (int, error) }, payload []byte) error {
	frame := make([]byte, 0, 10+len(payload))
	frame = append(frame, 0x81) // FIN + text opcode

	length := len(payload)
	if length <= 125 {
		frame = append(frame, byte(length))
	} else if length <= 65535 {
		frame = append(frame, 126)
		buf := make([]byte, 2)
		binary.BigEndian.PutUint16(buf, uint16(length))
		frame = append(frame, buf...)
	} else {
		frame = append(frame, 127)
		buf := make([]byte, 8)
		binary.BigEndian.PutUint64(buf, uint64(length))
		frame = append(frame, buf...)
	}

	frame = append(frame, payload...)
	_, err := conn.Write(frame)
	return err
}

func writeJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}

func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}
		next.ServeHTTP(w, r)
	})
}
