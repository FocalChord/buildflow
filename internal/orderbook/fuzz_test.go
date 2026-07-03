package orderbook_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/buildflow-dev/buildflow/internal/clock"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/orderbook"
	"github.com/buildflow-dev/buildflow/internal/recorder"
)

// FuzzOrderBook feeds arbitrary byte-driven operation sequences to the book
// and asserts the I2 audit after every single operation. This is the CI
// fuzz budget's order-book lane (goal §6).
func FuzzOrderBook(f *testing.F) {
	f.Add([]byte{0, 100, 1, 10, 2, 0, 3, 0, 4, 60, 5, 0, 6, 0})
	f.Add([]byte{0, 5, 1, 5, 3, 0, 1, 5, 2, 1, 0, 2})

	f.Fuzz(func(t *testing.T, ops []byte) {
		clk := clock.NewVirtual(t0)
		b := orderbook.New(clk, recorder.Nop{})
		var ids []core.OrderID
		hostSeq := 0

		for i := 0; i+1 < len(ops); i += 2 {
			op, arg := ops[i], int(ops[i+1])
			switch op % 8 {
			case 0:
				b.SetTarget(pk, arg)
			case 1:
				if o, err := b.Place(pk, arg%64+1, orderbook.Attempt{}, clk.Now().Add(time.Duration(arg)*time.Second)); err == nil {
					ids = append(ids, o.ID)
				}
			case 2:
				if len(ids) > 0 {
					host := core.HostID(fmt.Sprintf("h%d", hostSeq))
					if arg%4 == 0 && hostSeq > 0 {
						host = core.HostID(fmt.Sprintf("h%d", arg%hostSeq)) // maybe duplicate
					} else {
						hostSeq++
					}
					_ = b.Fill(pk, ids[arg%len(ids)], host)
				}
			case 3:
				if len(ids) > 0 {
					_ = b.Cancel(pk, ids[arg%len(ids)])
				}
			case 4:
				clk.Advance(time.Duration(arg) * time.Second)
				b.Tick(pk)
			case 5:
				if len(ids) > 0 {
					_ = b.Fail(pk, ids[arg%len(ids)], "fuzz")
				}
			case 6:
				b.AdoptHost(pk, core.HostID(fmt.Sprintf("h%d", hostSeq)))
				hostSeq++
			case 7:
				if hostSeq > 0 {
					b.HostGone(pk, core.HostID(fmt.Sprintf("h%d", arg%hostSeq)))
				}
			}
			if err := b.Audit(); err != nil {
				t.Fatalf("op %d (%d/%d): %v", i/2, op%8, arg, err)
			}
		}
	})
}
