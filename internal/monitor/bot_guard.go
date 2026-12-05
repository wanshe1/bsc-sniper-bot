package monitor

import "strings"

// Paid "bump bot" detection (e.g. contract 0x1de460f3 seen on Nova -61.7%, TurkeyCoin -24.4%):
// one address spamming sub-0.002 BNB buys to fake activity on the bonding curve.
const (
	bumpDustBNB         = 0.002 // a buy below this size is pure bump dust
	bumpExcludeDustBuys = 4     // >= 4 dust buys in window -> exclude the address from momentum metrics
	bumpRejectDustBuys  = 10    // >= 10 dust buys in window -> reject the token (heavy paid bumping)
)

// isStickyToxicReject reports reject reasons that describe a permanent property of the token's participant set
// (HFT bot cohort, drained farm wallets, paid bump bot). Such tokens are blocked from all future re-checks.
func isStickyToxicReject(reason string) bool {
	for _, p := range []string{"BOT_PVP_TRAP", "EMPTY_FARM_WALLETS", "BUMP_BOT_ACTIVITY"} {
		if strings.HasPrefix(reason, p) {
			return true
		}
	}
	return false
}
