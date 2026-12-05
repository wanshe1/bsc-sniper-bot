package notify

import (
	"bytes"
	"encoding/json"
	"fmt"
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
}

func New(cfg config.TelegramConfig) *Notifier {
	return &Notifier{
		cfg: cfg,
		client: &http.Client{
			Timeout: 5 * time.Second,
		},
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
		url := fmt.Sprintf("https://api.telegram.org/bot%s/sendMessage", c.BotToken)
		payload := map[string]any{
			"chat_id":                  c.ChatID,
			"text":                     fmt.Sprintf("*%s*\n%s", title, body),
			"parse_mode":               "Markdown",
			"disable_web_page_preview": true,
		}
		raw, _ := json.Marshal(payload)
		resp, err := n.client.Post(url, "application/json", bytes.NewReader(raw))
		if err != nil {
			log.Printf("[WARN] Telegram send failed: %v", err)
			return
		}
		_ = resp.Body.Close()
	}(cfg)
}
