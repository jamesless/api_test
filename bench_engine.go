package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type BenchConfig struct {
	URL         string `json:"url"`
	ApiKey      string `json:"apiKey"`
	Model       string `json:"model"`
	Concurrency int    `json:"concurrency"`
	Duration    int    `json:"duration"` // seconds
	Streaming   bool   `json:"streaming"`
	RPS         int    `json:"rps"` // requests per second, 0 = unlimited
}

type BenchProgress struct {
	Running         bool    `json:"running"`
	ElapsedSec      float64 `json:"elapsedSec"`
	TotalRequests   int64   `json:"totalRequests"`
	SuccessRequests int64   `json:"successRequests"`
	FailedRequests  int64   `json:"failedRequests"`
	AvgLatencyMs    float64 `json:"avgLatencyMs"`
	P50LatencyMs    float64 `json:"p50LatencyMs"`
	P99LatencyMs    float64 `json:"p99LatencyMs"`
	QPS             float64 `json:"qps"`
	AvgFirstTokenMs float64 `json:"avgFirstTokenMs"`
	CurrentRPS      float64 `json:"currentRps"`
}

type RequestResult struct {
	Success      bool
	LatencyMs    float64
	FirstTokenMs float64
	StatusCode   int
	Error        string
}

type BenchEngine struct {
	config     BenchConfig
	cancel     context.CancelFunc
	ctx        context.Context
	running    atomic.Bool
	mu         sync.Mutex
	results    []RequestResult
	startTime  time.Time
	onProgress func(BenchProgress)
}

func NewBenchEngine(config BenchConfig, onProgress func(BenchProgress)) *BenchEngine {
	return &BenchEngine{
		config:     config,
		onProgress: onProgress,
	}
}

func (e *BenchEngine) Start() {
	if e.running.Load() {
		return
	}
	e.running.Store(true)
	e.results = nil
	e.ctx, e.cancel = context.WithTimeout(context.Background(), time.Duration(e.config.Duration)*time.Second)
	e.startTime = time.Now()

	go e.run()
}

func (e *BenchEngine) Stop() {
	if e.cancel != nil {
		e.cancel()
	}
}

func (e *BenchEngine) run() {
	defer func() {
		e.running.Store(false)
		e.reportProgress()
	}()

	var wg sync.WaitGroup
	semaphore := make(chan struct{}, e.config.Concurrency)

	// RPS rate limiter (requests per second)
	var ticker *time.Ticker
	var tickerCh <-chan time.Time
	if e.config.RPS > 0 {
		interval := time.Second / time.Duration(e.config.RPS)
		ticker = time.NewTicker(interval)
		tickerCh = ticker.C
		defer ticker.Stop()
	}

	// Progress reporter
	progressTicker := time.NewTicker(500 * time.Millisecond)
	defer progressTicker.Stop()
	go func() {
		for {
			select {
			case <-progressTicker.C:
				e.reportProgress()
			case <-e.ctx.Done():
				return
			}
		}
	}()

	for {
		select {
		case <-e.ctx.Done():
			wg.Wait()
			return
		default:
		}

		// RPS control
		if tickerCh != nil {
			select {
			case <-tickerCh:
			case <-e.ctx.Done():
				wg.Wait()
				return
			}
		}

		// Concurrency control
		select {
		case semaphore <- struct{}{}:
		case <-e.ctx.Done():
			wg.Wait()
			return
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-semaphore }()

			result := e.doRequest()
			e.mu.Lock()
			e.results = append(e.results, result)
			e.mu.Unlock()
		}()
	}
}

func (e *BenchEngine) doRequest() RequestResult {
	start := time.Now()

	body := map[string]interface{}{
		"model": e.config.Model,
		"messages": []map[string]string{
			{"role": "user", "content": "Hello, this is a benchmark test request."},
		},
		"stream": e.config.Streaming,
	}
	bodyBytes, _ := json.Marshal(body)

	req, err := http.NewRequestWithContext(e.ctx, "POST", e.config.URL, bytes.NewReader(bodyBytes))
	if err != nil {
		return RequestResult{Success: false, LatencyMs: float64(time.Since(start).Milliseconds()), Error: err.Error()}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+e.config.ApiKey)

	client := &http.Client{Timeout: 30 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return RequestResult{Success: false, LatencyMs: float64(time.Since(start).Milliseconds()), Error: err.Error()}
	}
	defer resp.Body.Close()

	var firstTokenMs float64

	if e.config.Streaming {
		firstTokenMs = e.readStreamResponse(resp, start)
	} else {
		io.Copy(io.Discard, resp.Body)
	}

	latency := float64(time.Since(start).Milliseconds())
	success := resp.StatusCode == http.StatusOK

	return RequestResult{
		Success:      success,
		LatencyMs:    latency,
		FirstTokenMs: firstTokenMs,
		StatusCode:   resp.StatusCode,
	}
}

func (e *BenchEngine) readStreamResponse(resp *http.Response, start time.Time) float64 {
	var firstTokenMs float64
	firstToken := true
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "data: ") {
			if firstToken {
				firstTokenMs = float64(time.Since(start).Milliseconds())
				firstToken = false
			}
			if line == "data: [DONE]" {
				break
			}
		}
	}
	return firstTokenMs
}

func (e *BenchEngine) reportProgress() {
	if e.onProgress == nil {
		return
	}

	e.mu.Lock()
	results := make([]RequestResult, len(e.results))
	copy(results, e.results)
	e.mu.Unlock()

	elapsed := time.Since(e.startTime).Seconds()
	if elapsed < 0.001 {
		elapsed = 0.001
	}

	var totalSuccess, totalFail int64
	var sumLatency, sumFirstToken float64
	var latencies []float64
	var firstTokenCount int

	for _, r := range results {
		if r.Success {
			totalSuccess++
		} else {
			totalFail++
		}
		sumLatency += r.LatencyMs
		latencies = append(latencies, r.LatencyMs)
		if r.FirstTokenMs > 0 {
			sumFirstToken += r.FirstTokenMs
			firstTokenCount++
		}
	}

	total := int64(len(results))
	var avgLatency, p50, p99, avgFirstToken float64

	if total > 0 {
		avgLatency = sumLatency / float64(total)
		sort.Float64s(latencies)
		p50 = percentile(latencies, 50)
		p99 = percentile(latencies, 99)
	}
	if firstTokenCount > 0 {
		avgFirstToken = sumFirstToken / float64(firstTokenCount)
	}

	progress := BenchProgress{
		Running:         e.running.Load(),
		ElapsedSec:      math.Round(elapsed*100) / 100,
		TotalRequests:   total,
		SuccessRequests: totalSuccess,
		FailedRequests:  totalFail,
		AvgLatencyMs:    math.Round(avgLatency*100) / 100,
		P50LatencyMs:    math.Round(p50*100) / 100,
		P99LatencyMs:    math.Round(p99*100) / 100,
		QPS:             math.Round(float64(total)/elapsed*100) / 100,
		AvgFirstTokenMs: math.Round(avgFirstToken*100) / 100,
		CurrentRPS:      math.Round(float64(total)/elapsed*100) / 100,
	}

	e.onProgress(progress)
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	index := (p / 100) * float64(len(sorted)-1)
	lower := int(math.Floor(index))
	upper := int(math.Ceil(index))
	if lower == upper {
		return sorted[lower]
	}
	frac := index - float64(lower)
	return sorted[lower]*(1-frac) + sorted[upper]*frac
}
