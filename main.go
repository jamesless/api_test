package main

import (
	"embed"
	"flag"
	"io/fs"
	"log"
	"net/http"
)

//go:embed static
var staticFS embed.FS

func main() {
	noMock := flag.Bool("no-mock", false, "disable built-in mock server")
	mockAddr := flag.String("mock-addr", ":9090", "mock server listen address")
	benchAddr := flag.String("addr", ":8080", "bench server listen address")
	flag.Parse()

	// Start mock server
	if !*noMock {
		mockServer := startMockServer(*mockAddr)
		go func() {
			log.Printf("[Mock] Server starting on %s", *mockAddr)
			if err := mockServer.ListenAndServe(); err != http.ErrServerClosed {
				log.Printf("[Mock] Server failed: %v (use --no-mock to skip)", err)
			}
		}()
	}

	// Setup bench server
	mux := http.NewServeMux()

	handler := NewBenchHandler()
	handler.RegisterRoutes(mux)

	staticContent, _ := fs.Sub(staticFS, "static")
	mux.Handle("/", http.FileServer(http.FS(staticContent)))

	benchServer := &http.Server{
		Addr:    *benchAddr,
		Handler: corsMiddleware(mux),
	}

	log.Printf("[Bench] Web UI on http://localhost%s", *benchAddr)
	if !*noMock {
		log.Printf("[Mock]  API server on http://localhost%s/v1/chat/completions", *mockAddr)
	}
	if err := benchServer.ListenAndServe(); err != http.ErrServerClosed {
		log.Fatalf("[Bench] Server failed: %v", err)
	}
}
