package notify

import (
	"bytes"
	"encoding/json"
	"fmt"
	"html"
	"io"
	"log"
	"net/http"
	"sync"
	"time"

	"bsc-sniper-bot/internal/config"
)

type Notifier struct {
	mu     sync.RWMutex
	cfg    config.TelegramConfig
	client *http.Client
	sem    chan struct{}
}

func New(cfg config.TelegramConfig) *Notifier {
	return &Notifier{
		cfg: cfg,
		client: &http.Client{
			Timeout: 5 * time.Second,
		},
		sem: make(chan struct{}, 4),
	}
}

func (n *Notifier) UpdateConfig(cfg config.TelegramConfig) {
	n.mu.Lock()
	n.cfg = cfg
	n.mu.Unlock()
}

func (n *Notifier) Send(title, body string) {
	msg := fmt.Sprintf("[%s] %s", title, body)
	log.Println(msg)

	n.mu.RLock()
	cfg := n.cfg
	n.mu.RUnlock()

	if !cfg.Enabled || cfg.BotToken == "" || cfg.ChatID == "" {
		return
	}
	go func(c config.TelegramConfig) {
		if n.sem != nil {
			select {
			case n.sem <- struct{}{}:
				defer func() { <-n.sem }()
			default:
				log.Printf("[WARN] Telegram send dropped (concurrency cap reached): %s", title)
				return
			}
		}
		url := fmt.Sprintf("https://api.telegram.org/bot%s/sendMessage", c.BotToken)
		payload := map[string]any{
			"chat_id":                  c.ChatID,
			"text":                     fmt.Sprintf("<b>%s</b>\n%s", html.EscapeString(title), html.EscapeString(body)),
			"parse_mode":               "HTML",
			"disable_web_page_preview": true,
		}
		raw, _ := json.Marshal(payload)
		resp, err := n.client.Post(url, "application/json", bytes.NewReader(raw))
		if err != nil {
			log.Printf("[WARN] Telegram send failed: %v", err)
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
			log.Printf("[WARN] Telegram API HTTP %d: %s", resp.StatusCode, string(errBody))
			return
		}
		_, _ = io.Copy(io.Discard, resp.Body)
	}(cfg)
}
