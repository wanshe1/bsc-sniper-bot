package trader

import (
	"errors"
	"testing"
)

func TestIsEVMRevertError(t *testing.T) {
	for _, msg := range []string{
		"execution reverted",
		"execution reverted: TransferHelper: TRANSFER_FROM_FAILED",
		"Pancake: INSUFFICIENT_OUTPUT_AMOUNT",
		"vm execution error: revert",
	} {
		if !isEVMRevertError(errors.New(msg)) {
			t.Fatalf("expected revert match for %q", msg)
		}
	}
	for _, msg := range []string{
		"context deadline exceeded",
		"EOF",
		"429 Too Many Requests",
		"insufficient funds for gas * price + value",
	} {
		if isEVMRevertError(errors.New(msg)) {
			t.Fatalf("should NOT treat transport/gas error %q as EVM revert", msg)
		}
	}
}
