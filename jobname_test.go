package etllog

import (
	"strings"
	"testing"
)

func TestValidateJobName(t *testing.T) {
	valid := []string{
		"sales.pg_to_bq.orders",
		"finance.snowflake_to_gcs.daily_ledger_export",
		"marketing.click-events",
		"orders",
		"2026_backfill.orders",
		strings.Repeat("a", maxJobNameLen),
	}
	invalid := []string{
		"",
		"Sales.Orders",
		"sales orders",
		"sales..orders",
		".sales",
		"sales.",
		"_sales",
		"-sales",
		"sales._orders",
		"sales.-orders",
		"sales/orders",
		strings.Repeat("a", maxJobNameLen+1),
	}
	for _, n := range valid {
		if err := ValidateJobName(n); err != nil {
			t.Errorf("ValidateJobName(%q) = %v, want nil", n, err)
		}
	}
	for _, n := range invalid {
		if ValidateJobName(n) == nil {
			t.Errorf("ValidateJobName(%q) = nil, want error", n)
		}
	}
}
