package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"io"
	"log"
	"net/http"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/guybonneof/tailgate-otel/internal/budget"
)

const maxBody = 32 << 20 // 32 MiB per OTLP request

func main() {
	cfgPath := flag.String("config", "config.json", "path to the JSON config file")
	listen := flag.String("listen", "", "override the listen address")
	flag.Parse()

	cfg, err := LoadConfig(*cfgPath)
	if err != nil {
		log.Fatalf("config: %v", err)
	}
	if *listen != "" {
		cfg.Listen = *listen
	}

	sampler := NewSampler(cfg)
	client := &http.Client{Timeout: 10 * time.Second}
	var limiter *budget.Budget
	if cfg.MaxSpansPerSec > 0 {
		limiter = budget.New(cfg.MaxSpansPerSec)
		log.Printf("forward budget: %d spans/s", cfg.MaxSpansPerSec)
	}
	var wg sync.WaitGroup

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/traces", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, maxBody))
		if err != nil {
			writePartial(w, http.StatusBadRequest, "read body: "+err.Error())
			return
		}
		if _, err := sampler.Add(body); err != nil {
			writePartial(w, http.StatusBadRequest, "decode OTLP JSON: "+err.Error())
			return
		}
		writePartial(w, http.StatusOK, "")
	})
	mux.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(sampler.Stats())
	})
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok\n")
	})

	srv := &http.Server{Addr: cfg.Listen, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	interval := cfg.DecisionWait.Std() / 4
	if interval < 50*time.Millisecond {
		interval = 50 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ticker.C:
				forwardAll(client, cfg.Downstream, sampler.Flush(), limiter)
			case <-ctx.Done():
				ticker.Stop()
				forwardAll(client, cfg.Downstream, sampler.Flush(), limiter)
				return
			}
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen %s: %v", cfg.Listen, err)
		}
	}()
	log.Printf("tailgate listening on %s, forwarding kept traces to %s", cfg.Listen, cfg.Downstream)

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("shutdown: %v", err)
	}
	wg.Wait()
	log.Print("stopped")
}

func writePartial(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	resp := map[string]any{}
	if msg != "" {
		resp["partialSuccess"] = map[string]string{"errorMessage": msg}
	}
	_ = json.NewEncoder(w).Encode(resp)
}

// forwardAll pushes kept traces downstream. Failures are logged and dropped:
// a sampling proxy should not stall ingestion for a slow backend.
func forwardAll(client *http.Client, url string, payloads []otlpPayload, limiter *budget.Budget) {
	throttled := 0
	for _, p := range payloads {
		if limiter != nil && !limiter.Allow(p.SpanCount()) {
			throttled++
			continue
		}
		body, err := json.Marshal(p)
		if err != nil {
			log.Printf("marshal: %v", err)
			continue
		}
		req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			log.Printf("request %s: %v", url, err)
			continue
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Tailgate-Spans", strconv.Itoa(p.SpanCount()))
		resp, err := client.Do(req)
		if err != nil {
			log.Printf("forward %s: %v", url, err)
			continue
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode >= 300 {
			log.Printf("forward %s: status %d", url, resp.StatusCode)
		}
	}
	if throttled > 0 {
		log.Printf("budget: dropped %d kept trace(s)", throttled)
	}
}
