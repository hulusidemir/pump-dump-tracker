package notifier

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/spymeta/pump-dump-tracker/internal/config"
	"github.com/spymeta/pump-dump-tracker/internal/exchange"
)

// TelegramNotifier sends alerts via Telegram Bot API.
type TelegramNotifier struct {
	cfg     *config.TelegramConfig
	alertCh <-chan exchange.TelegramAlert
	client  *http.Client
}

// NewTelegramNotifier creates a new Telegram notifier.
func NewTelegramNotifier(cfg *config.TelegramConfig, alertCh <-chan exchange.TelegramAlert) *TelegramNotifier {
	return &TelegramNotifier{
		cfg:     cfg,
		alertCh: alertCh,
		client: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

// SendDirect sends a raw text message to Telegram, bypassing the alert channel.
// Used for lifecycle events (startup, shutdown, panic).
func (tn *TelegramNotifier) SendDirect(text string) {
	if tn.cfg.BotToken == "" || tn.cfg.ChatID == "" {
		log.Println("[TELEGRAM] bot_token or chat_id not configured, skipping direct send")
		return
	}
	// Use a short-lived background context so the message is sent even during shutdown.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tn.sendMessage(ctx, text)
}

// Run starts the notifier goroutine. Blocks until ctx is cancelled.
func (tn *TelegramNotifier) Run(ctx context.Context) {
	if tn.cfg.BotToken == "" || tn.cfg.ChatID == "" {
		log.Println("[TELEGRAM] bot_token or chat_id not configured, notifications disabled")
		// Still drain the channel to prevent blocking
		for {
			select {
			case <-ctx.Done():
				return
			case _, ok := <-tn.alertCh:
				if !ok {
					return
				}
			}
		}
	}

	for {
		select {
		case <-ctx.Done():
			return
		case alert, ok := <-tn.alertCh:
			if !ok {
				return
			}
			tn.send(ctx, alert)
		}
	}
}

func (tn *TelegramNotifier) send(ctx context.Context, alert exchange.TelegramAlert) {
	text := fmt.Sprintf(
		"🚨 *PUMP ANOMALİSİ TESPİT EDİLDİ*\n\n"+
			"*Parite:* `%s`\n"+
			"*Giriş Fiyatı (Simüle Ask):* `%.8f`\n"+
			"*Alış Hacmi Oranı:* `%.2f%%`\n"+
			"*Z-Skoru:* `%.2f`\n"+
			"*Bybit Emir Defteri Dengesizliği:* `%.2fx`\n"+
			"*Binance Emir Defteri Dengesizliği:* `%.2fx`\n"+
			"*Zaman:* `%s`",
		alert.Symbol,
		alert.EntryPrice,
		alert.BuyVolumeRatio*100,
		alert.ZScore,
		alert.BybitImbalance,
		alert.BinanceImbalance,
		time.UnixMilli(alert.Timestamp).UTC().Format("2006-01-02 15:04:05 UTC"),
	)

	tn.sendMessage(ctx, text)
}

func (tn *TelegramNotifier) sendMessage(ctx context.Context, text string) {
	url := fmt.Sprintf("https://api.telegram.org/bot%s/sendMessage", tn.cfg.BotToken)

	payload := map[string]interface{}{
		"chat_id":    tn.cfg.ChatID,
		"text":       text,
		"parse_mode": "Markdown",
	}

	body, err := json.Marshal(payload)
	if err != nil {
		log.Printf("[TELEGRAM] marshal error: %v", err)
		return
	}

	// Retry with backoff on failure
	maxRetries := 3
	for attempt := 0; attempt < maxRetries; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			log.Printf("[TELEGRAM] request build error: %v", err)
			return
		}
		req.Header.Set("Content-Type", "application/json")

		resp, err := tn.client.Do(req)
		if err != nil {
			log.Printf("[TELEGRAM] send error (attempt %d): %v", attempt+1, err)
			backoff := time.Duration(1<<uint(attempt)) * time.Second
			select {
			case <-time.After(backoff):
				continue
			case <-ctx.Done():
				return
			}
		}

		respBody, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		if resp.StatusCode == http.StatusOK {
			log.Printf("[TELEGRAM] alert sent successfully")
			return
		}

		if resp.StatusCode == 429 {
			// Rate limited — back off longer
			retryAfter := 5 * time.Second
			log.Printf("[TELEGRAM] rate limited, retrying after %v", retryAfter)
			select {
			case <-time.After(retryAfter):
				continue
			case <-ctx.Done():
				return
			}
		}

		log.Printf("[TELEGRAM] send failed (attempt %d): status=%d body=%s",
			attempt+1, resp.StatusCode, string(respBody))

		if resp.StatusCode >= 500 {
			backoff := time.Duration(1<<uint(attempt)) * time.Second
			select {
			case <-time.After(backoff):
				continue
			case <-ctx.Done():
				return
			}
		}

		// Client error (4xx other than 429) — don't retry
		return
	}
}
