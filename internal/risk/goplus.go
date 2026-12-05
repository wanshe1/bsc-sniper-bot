package risk

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/common"
)

type GoPlusInfo struct {
	Found              bool
	IsOpenSource       bool
	IsHoneypot         bool
	IsMintable         bool
	IsBlacklisted      bool
	SlippageModifiable bool
	CanTakeBackOwner   bool
	HolderCount        string
	LockedLPPct        float64
}

type GoPlusClient struct {
	httpClient *http.Client
}

func NewGoPlusClient() *GoPlusClient {
	return &GoPlusClient{
		httpClient: &http.Client{
			Timeout: 1200 * time.Millisecond,
		},
	}
}

func (g *GoPlusClient) FetchBSCTokenSecurity(ctx context.Context, token common.Address) (*GoPlusInfo, error) {
	addrLower := strings.ToLower(token.Hex())
	url := fmt.Sprintf("https://api.gopluslabs.io/api/v1/token_security/56?contract_addresses=%s", addrLower)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := g.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var payload struct {
		Code   int                       `json:"code"`
		Result map[string]map[string]any `json:"result"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return nil, err
	}

	entry, ok := payload.Result[addrLower]
	if !ok || len(entry) == 0 {
		return &GoPlusInfo{Found: false}, nil
	}

	flag := func(k string) bool {
		v, exists := entry[k]
		if !exists {
			return false
		}
		s, _ := v.(string)
		return s == "1"
	}
	str := func(k string) string {
		v, _ := entry[k].(string)
		return v
	}

	var lockedPct float64
	if rawHolders, ok := entry["lp_holders"].([]any); ok {
		for _, item := range rawHolders {
			hm, ok := item.(map[string]any)
			if !ok {
				continue
			}
			isLocked := false
			switch lv := hm["is_locked"].(type) {
			case float64:
				isLocked = lv == 1
			case string:
				isLocked = lv == "1"
			}
			if !isLocked {
				continue
			}
			if pStr, ok := hm["percent"].(string); ok {
				if pf, err := strconv.ParseFloat(pStr, 64); err == nil && pf > 0 {
					lockedPct += pf * 100.0
				}
			}
		}
	}
	if lockedPct > 100.0 {
		lockedPct = 100.0
	}

	return &GoPlusInfo{
		Found:              true,
		IsOpenSource:       flag("is_open_source"),
		IsHoneypot:         flag("is_honeypot"),
		IsMintable:         flag("is_mintable"),
		IsBlacklisted:      flag("is_blacklisted"),
		SlippageModifiable: flag("slippage_modifiable"),
		CanTakeBackOwner:   flag("can_take_back_ownership"),
		HolderCount:        str("holder_count"),
		LockedLPPct:        lockedPct,
	}, nil
}
