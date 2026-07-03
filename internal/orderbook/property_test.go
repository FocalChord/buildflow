package orderbook_test

import (
	"fmt"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/buildflow-dev/buildflow/internal/clock"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/orderbook"
	"github.com/buildflow-dev/buildflow/internal/recorder"
)

// TestOrderBookProperties drives random operation sequences against the book
// and checks I2 after every operation:
//   - Audit() always passes (outstanding ≤ gap, internal truth),
//   - cancel shrinks the ask by exactly the order's remainder,
//   - fills move exactly one unit from ask to running, never twice per host,
//   - target cuts restore the invariant immediately.
func TestOrderBookProperties(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		clk := clock.NewVirtual(t0)
		b := orderbook.New(clk, recorder.Nop{})
		hostSeq := 0
		var placed []core.OrderID

		rt.Repeat(map[string]func(*rapid.T){
			"settarget": func(rt *rapid.T) {
				n := rapid.IntRange(0, 200).Draw(rt, "target")
				b.SetTarget(pk, n)
				check(rt, b)
			},
			"place": func(rt *rapid.T) {
				qty := rapid.IntRange(1, 50).Draw(rt, "qty")
				gap := b.Gap(pk)
				o, err := b.Place(pk, qty, orderbook.Attempt{}, clk.Now().Add(time.Duration(rapid.IntRange(1, 120).Draw(rt, "ttl"))*time.Second))
				if qty <= gap && err != nil {
					rt.Fatalf("place %d within gap %d failed: %v", qty, gap, err)
				}
				if qty > gap && err == nil {
					rt.Fatalf("place %d beyond gap %d accepted — windup", qty, gap)
				}
				if err == nil {
					placed = append(placed, o.ID)
				}
				check(rt, b)
			},
			"fill": func(rt *rapid.T) {
				if len(placed) == 0 {
					return
				}
				id := placed[rapid.IntRange(0, len(placed)-1).Draw(rt, "ord")]
				var host core.HostID
				if rapid.Bool().Draw(rt, "dup") && hostSeq > 0 {
					host = core.HostID(fmt.Sprintf("h%d", rapid.IntRange(0, hostSeq-1).Draw(rt, "dupidx")))
				} else {
					host = core.HostID(fmt.Sprintf("h%d", hostSeq))
					hostSeq++
				}
				before := b.Running(pk)
				err := b.Fill(pk, id, host)
				after := b.Running(pk)
				if err == nil && after != before+1 {
					rt.Fatalf("clean fill changed running by %d", after-before)
				}
				check(rt, b)
			},
			"cancel": func(rt *rapid.T) {
				if len(placed) == 0 {
					return
				}
				id := placed[rapid.IntRange(0, len(placed)-1).Draw(rt, "ord")]
				outBefore := b.Outstanding(pk)
				var rem int
				for _, o := range b.OpenOrders(pk) {
					if o.ID == id {
						rem = o.Remaining()
					}
				}
				if err := b.Cancel(pk, id); err != nil {
					rt.Fatalf("cancel: %v", err)
				}
				if got := b.Outstanding(pk); got != outBefore-rem {
					rt.Fatalf("cancel shrank ask by %d, want %d", outBefore-got, rem)
				}
				check(rt, b)
			},
			"fail": func(rt *rapid.T) {
				if len(placed) == 0 {
					return
				}
				id := placed[rapid.IntRange(0, len(placed)-1).Draw(rt, "ord")]
				_ = b.Fail(pk, id, "ICE")
				check(rt, b)
			},
			"tick": func(rt *rapid.T) {
				clk.Advance(time.Duration(rapid.IntRange(1, 300).Draw(rt, "adv")) * time.Second)
				b.Tick(pk)
				check(rt, b)
			},
			"adopt": func(rt *rapid.T) {
				b.AdoptHost(pk, core.HostID(fmt.Sprintf("h%d", hostSeq)))
				hostSeq++
				check(rt, b)
			},
			"lose": func(rt *rapid.T) {
				if hostSeq == 0 {
					return
				}
				b.HostGone(pk, core.HostID(fmt.Sprintf("h%d", rapid.IntRange(0, hostSeq-1).Draw(rt, "idx"))))
				check(rt, b)
			},
		})
	})
}

func check(rt *rapid.T, b *orderbook.Book) {
	if err := b.Audit(); err != nil {
		rt.Fatalf("I2 audit failed: %v", err)
	}
	if b.Outstanding(pk) < 0 || b.Running(pk) < 0 {
		rt.Fatalf("negative accounting: outstanding %d running %d", b.Outstanding(pk), b.Running(pk))
	}
}
