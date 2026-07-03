package qos_test

import (
	"testing"
	"time"

	"github.com/buildflow-dev/buildflow/internal/clock"
	"github.com/buildflow-dev/buildflow/internal/qos"
)

var t0 = time.Date(2026, 3, 2, 8, 55, 0, 0, time.UTC)

func TestBurstThenMetered(t *testing.T) {
	clk := clock.NewVirtual(t0)
	m := qos.New(clk, 5, 60) // burst 5, refill 1/s

	for i := range 5 {
		if !m.Admit("mega") {
			t.Fatalf("admit %d within burst refused", i)
		}
	}
	if m.Admit("mega") {
		t.Fatal("admit beyond burst must be refused (N7)")
	}
	// Another tenant is unaffected: the wave consumed its own headroom.
	if !m.Admit("small") {
		t.Fatal("unrelated tenant must be admitted")
	}
}

func TestRefillRestoresCredits(t *testing.T) {
	clk := clock.NewVirtual(t0)
	m := qos.New(clk, 2, 60) // 1 credit/s
	for i := range 2 {
		if !m.Admit("t") {
			t.Fatalf("burst admit %d refused", i)
		}
	}
	if m.Admit("t") {
		t.Fatal("exhausted")
	}
	clk.Advance(1 * time.Second)
	if !m.Admit("t") {
		t.Fatal("1s at 1/s must restore one credit")
	}
	if m.Admit("t") {
		t.Fatal("only one credit was restored")
	}
}

func TestRefillCapsAtBurst(t *testing.T) {
	clk := clock.NewVirtual(t0)
	m := qos.New(clk, 3, 60)
	if !m.Admit("t") {
		t.Fatal("first")
	}
	clk.Advance(time.Hour) // would refill 3600 credits uncapped
	for i := range 3 {
		if !m.Admit("t") {
			t.Fatalf("admit %d within cap refused", i)
		}
	}
	if m.Admit("t") {
		t.Fatal("bucket must cap at burst")
	}
}

func TestTickPrunesIdleTenants(t *testing.T) {
	clk := clock.NewVirtual(t0)
	m := qos.New(clk, 2, 60)
	m.Admit("a")
	m.Admit("b")
	if m.Tenants() != 2 {
		t.Fatalf("tenants = %d, want 2", m.Tenants())
	}
	clk.Advance(time.Minute)
	m.Tick()
	if m.Tenants() != 0 {
		t.Fatalf("tenants after idle prune = %d, want 0 (soak_week: bounded state)", m.Tenants())
	}
	// Pruned tenants come back with a full bucket, not a stale one.
	if !m.Admit("a") {
		t.Fatal("pruned tenant must re-admit")
	}
}
