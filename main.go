package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/nbd-wtf/go-nostr"
	"github.com/nbd-wtf/go-nostr/nip19"
)

const (
	dvmKindImageGen     = 5100
	dvmKindImageResult  = 6100
	dvmKindStatus       = 7000
	dvmKindAnnouncement = 31990
	defaultPriceSats    = 1000
	maxPromptLen        = 500
	invoicePollInterval = 5 * time.Second
	invoicePollTimeout  = 10 * time.Minute
	fluxModel           = "@cf/black-forest-labs/flux-1-schnell"
)

var relays = []string{
	"wss://relay.damus.io",
	"wss://nos.lol",
	"wss://relay.primal.net",
}

type Config struct {
	NostrNsec   string
	LNbitsURL   string
	LNbitsKey   string
	LNbitsAuth  string // basic auth user:pass
	CFAccountID string
	CFAPIKey    string
	CFEmail     string
}

func loadConfig() Config {
	return Config{
		NostrNsec:   os.Getenv("NOSTR_NSEC"),
		LNbitsURL:   envOr("LNBITS_URL", "https://lnbits.klabo.world"),
		LNbitsKey:   os.Getenv("LNBITS_KEY"),
		LNbitsAuth:  os.Getenv("LNBITS_AUTH"),
		CFAccountID: os.Getenv("CF_ACCOUNT_ID"),
		CFAPIKey:    os.Getenv("CF_API_KEY"),
		CFEmail:     os.Getenv("CF_EMAIL"),
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	cfg := loadConfig()
	if cfg.NostrNsec == "" || cfg.LNbitsKey == "" || cfg.CFAccountID == "" {
		log.Fatal("Required env vars: NOSTR_NSEC, LNBITS_KEY, CF_ACCOUNT_ID, CF_API_KEY, CF_EMAIL, LNBITS_AUTH")
	}

	var sk string
	if strings.HasPrefix(cfg.NostrNsec, "nsec") {
		_, v, err := nip19.Decode(cfg.NostrNsec)
		if err != nil {
			log.Fatalf("failed to decode nsec: %v", err)
		}
		sk = v.(string)
	} else {
		sk = cfg.NostrNsec
	}
	pub, _ := nostr.GetPublicKey(sk)
	log.Printf("DVM pubkey: %s", pub)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		log.Println("Shutting down...")
		cancel()
	}()

	pool := nostr.NewSimplePool(ctx)

	// Publish NIP-89 announcement
	publishAnnouncement(ctx, pool, sk, pub)

	var processed sync.Map

	// Subscribe to kind 5100 with continuous listening
	since := nostr.Timestamp(time.Now().Add(-60 * time.Second).Unix())
	filters := nostr.Filters{{
		Kinds: []int{dvmKindImageGen},
		Since: &since,
	}}

	log.Printf("Subscribing to kind %d on %v", dvmKindImageGen, relays)

	for ev := range pool.SubMany(ctx, relays, filters) {
		go handleRequest(ctx, ev.Event, sk, pub, cfg, &processed, pool)
	}

	log.Println("Subscription ended")
}

func handleRequest(ctx context.Context, ev *nostr.Event, sk, pub string, cfg Config, processed *sync.Map, pool *nostr.SimplePool) {
	if _, loaded := processed.LoadOrStore(ev.ID, true); loaded {
		return
	}

	// Skip events older than 5 minutes
	if time.Since(time.Unix(int64(ev.CreatedAt), 0)) > 5*time.Minute {
		log.Printf("Skipping old event %s (age: %v)", ev.ID[:8], time.Since(time.Unix(int64(ev.CreatedAt), 0)))
		return
	}

	// Skip if targeted at another DVM (has p tag pointing elsewhere)
	for _, tag := range ev.Tags {
		if tag[0] == "p" && len(tag) > 1 && tag[1] != pub {
			log.Printf("Skipping event %s: targeted at %s", ev.ID[:8], tag[1][:8])
			return
		}
	}

	log.Printf("Processing request %s from %s", ev.ID[:8], ev.PubKey[:8])

	// Extract prompt from i tag
	prompt := ""
	for _, tag := range ev.Tags {
		if tag[0] == "i" && len(tag) > 1 {
			prompt = tag[1]
			break
		}
	}
	if prompt == "" {
		log.Printf("No prompt in event %s", ev.ID[:8])
		sendStatus(ctx, pool, sk, pub, ev, "error", "No prompt found. Use an 'i' tag with your image description.")
		return
	}
	if len(prompt) > maxPromptLen {
		prompt = prompt[:maxPromptLen]
	}

	// Check if this contains shell commands (skip CI/automation requests)
	for _, tag := range ev.Tags {
		if tag[0] == "cmd" || tag[0] == "secret" {
			log.Printf("Skipping CI/automation event %s", ev.ID[:8])
			return
		}
	}

	// Determine price from bid tag
	priceSats := defaultPriceSats
	for _, tag := range ev.Tags {
		if tag[0] == "bid" && len(tag) > 1 {
			var bid int
			fmt.Sscanf(tag[1], "%d", &bid)
			if bid > 0 {
				// Bid is in msats in NIP-90
				priceSats = bid / 1000
				if priceSats < 100 {
					priceSats = 100
				}
			}
		}
	}

	// Create LNbits invoice
	invoice, paymentHash, err := createInvoice(cfg, priceSats, fmt.Sprintf("DVM Image: %.50s", prompt))
	if err != nil {
		log.Printf("Invoice creation failed: %v", err)
		sendStatus(ctx, pool, sk, pub, ev, "error", "Failed to create Lightning invoice")
		return
	}

	log.Printf("Invoice created: %d sats, hash: %s", priceSats, paymentHash[:8])
	sendPaymentRequired(ctx, pool, sk, pub, ev, invoice, priceSats)

	paid := pollForPayment(ctx, cfg, paymentHash)
	if !paid {
		log.Printf("Payment timeout for %s", ev.ID[:8])
		return
	}

	log.Printf("PAID! Generating image for %s...", ev.ID[:8])
	sendStatus(ctx, pool, sk, pub, ev, "processing", "Generating image with FLUX.1 Schnell...")

	imageData, err := generateImage(cfg, prompt)
	if err != nil {
		log.Printf("Image gen failed: %v", err)
		sendStatus(ctx, pool, sk, pub, ev, "error", fmt.Sprintf("Generation failed: %v", err))
		return
	}

	log.Printf("Image generated: %d bytes for %s", len(imageData), ev.ID[:8])
	sendResult(ctx, pool, sk, pub, ev, imageData)
	log.Printf("DELIVERED result for %s — %d sats earned!", ev.ID[:8], priceSats)
}

func publishAnnouncement(ctx context.Context, pool *nostr.SimplePool, sk, pub string) {
	content := `{"name":"Maximum Sats AI Image Gen","about":"AI image generation via FLUX.1 Schnell. Send kind 5100 with 'i' tag prompt. Pay via Lightning.","picture":"https://maximumsats.com/favicon.ico","nip90Params":{"size":{"required":false,"values":["512x512"]}}}`

	ev := nostr.Event{
		Kind:      dvmKindAnnouncement,
		PubKey:    pub,
		CreatedAt: nostr.Now(),
		Tags: nostr.Tags{
			{"d", "maximum-sats-imagegen"},
			{"k", fmt.Sprintf("%d", dvmKindImageGen)},
			{"t", "image-generation"},
		},
		Content: content,
	}
	ev.Sign(sk)

	for _, url := range relays {
		relay, err := pool.EnsureRelay(url)
		if err != nil {
			log.Printf("Failed to connect to %s: %v", url, err)
			continue
		}
		if err := relay.Publish(ctx, ev); err != nil {
			log.Printf("Announcement failed on %s: %v", url, err)
		} else {
			log.Printf("Announced on %s", url)
		}
	}
}

func sendStatus(ctx context.Context, pool *nostr.SimplePool, sk, pub string, req *nostr.Event, status, msg string) {
	ev := nostr.Event{
		Kind:      dvmKindStatus,
		PubKey:    pub,
		CreatedAt: nostr.Now(),
		Tags: nostr.Tags{
			{"e", req.ID},
			{"p", req.PubKey},
			{"status", status, msg},
		},
	}
	ev.Sign(sk)
	publishToRelays(ctx, pool, ev)
}

func sendPaymentRequired(ctx context.Context, pool *nostr.SimplePool, sk, pub string, req *nostr.Event, bolt11 string, amountSats int) {
	ev := nostr.Event{
		Kind:      dvmKindStatus,
		PubKey:    pub,
		CreatedAt: nostr.Now(),
		Tags: nostr.Tags{
			{"e", req.ID},
			{"p", req.PubKey},
			{"status", "payment-required"},
			{"amount", fmt.Sprintf("%d", amountSats*1000), bolt11},
		},
	}
	ev.Sign(sk)
	publishToRelays(ctx, pool, ev)
}

func sendResult(ctx context.Context, pool *nostr.SimplePool, sk, pub string, req *nostr.Event, imageData []byte) {
	b64 := base64.StdEncoding.EncodeToString(imageData)
	dataURI := "data:image/png;base64," + b64

	reqJSON, _ := json.Marshal(req)
	ev := nostr.Event{
		Kind:      dvmKindImageResult,
		PubKey:    pub,
		CreatedAt: nostr.Now(),
		Tags: nostr.Tags{
			{"e", req.ID},
			{"p", req.PubKey},
			{"request", string(reqJSON)},
		},
		Content: dataURI,
	}
	ev.Sign(sk)
	publishToRelays(ctx, pool, ev)
}

func publishToRelays(ctx context.Context, pool *nostr.SimplePool, ev nostr.Event) {
	for _, url := range relays {
		relay, err := pool.EnsureRelay(url)
		if err != nil {
			continue
		}
		relay.Publish(ctx, ev)
	}
}

func createInvoice(cfg Config, amountSats int, memo string) (bolt11 string, paymentHash string, err error) {
	body, _ := json.Marshal(map[string]interface{}{
		"out":    false,
		"amount": amountSats,
		"memo":   memo,
	})

	req, _ := http.NewRequest("POST", cfg.LNbitsURL+"/api/v1/payments", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Api-Key", cfg.LNbitsKey)
	if cfg.LNbitsAuth != "" {
		parts := strings.SplitN(cfg.LNbitsAuth, ":", 2)
		if len(parts) == 2 {
			req.SetBasicAuth(parts[0], parts[1])
		}
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", "", fmt.Errorf("lnbits request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 && resp.StatusCode != 201 {
		respBody, _ := io.ReadAll(resp.Body)
		return "", "", fmt.Errorf("lnbits returned %d: %s", resp.StatusCode, string(respBody))
	}

	var result struct {
		PaymentRequest string `json:"payment_request"`
		PaymentHash    string `json:"payment_hash"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return "", "", fmt.Errorf("decode failed: %w", err)
	}
	return result.PaymentRequest, result.PaymentHash, nil
}

func pollForPayment(ctx context.Context, cfg Config, paymentHash string) bool {
	deadline := time.After(invoicePollTimeout)
	ticker := time.NewTicker(invoicePollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return false
		case <-deadline:
			return false
		case <-ticker.C:
			paid, err := checkPayment(cfg, paymentHash)
			if err != nil {
				log.Printf("Payment check error: %v", err)
				continue
			}
			if paid {
				return true
			}
		}
	}
}

func checkPayment(cfg Config, paymentHash string) (bool, error) {
	req, _ := http.NewRequest("GET", cfg.LNbitsURL+"/api/v1/payments/"+paymentHash, nil)
	req.Header.Set("X-Api-Key", cfg.LNbitsKey)
	if cfg.LNbitsAuth != "" {
		parts := strings.SplitN(cfg.LNbitsAuth, ":", 2)
		if len(parts) == 2 {
			req.SetBasicAuth(parts[0], parts[1])
		}
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()

	var result struct {
		Paid bool `json:"paid"`
	}
	json.NewDecoder(resp.Body).Decode(&result)
	return result.Paid, nil
}

func generateImage(cfg Config, prompt string) ([]byte, error) {
	body, _ := json.Marshal(map[string]interface{}{
		"prompt": prompt,
		"steps":  4,
	})

	url := fmt.Sprintf("https://api.cloudflare.com/client/v4/accounts/%s/ai/run/%s", cfg.CFAccountID, fluxModel)
	req, _ := http.NewRequest("POST", url, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Auth-Email", cfg.CFEmail)
	req.Header.Set("X-Auth-Key", cfg.CFAPIKey)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("cf ai request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		respBody, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("cf ai returned %d: %s", resp.StatusCode, string(respBody))
	}

	// REST API returns JSON: {"result":{"image":"base64..."},"success":true}
	var result struct {
		Result struct {
			Image string `json:"image"`
		} `json:"result"`
		Success bool `json:"success"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("decode cf response: %w", err)
	}
	if !result.Success || result.Result.Image == "" {
		return nil, fmt.Errorf("cf ai returned no image")
	}

	return base64.StdEncoding.DecodeString(result.Result.Image)
}
