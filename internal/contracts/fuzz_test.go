package contracts_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/buildflow-dev/buildflow/internal/clock"
	"github.com/buildflow-dev/buildflow/internal/contracts"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/recorder"
)

// FuzzGuard drives the guard with arbitrary interleavings of placements,
// removals, contract flips, clock advances, authorizations and redemptions,
// and asserts the N2 invariant (I1) after every operation: a receipt is
// never issued for a host that holds any step, and never for preempting a
// step whose effective contract is PROTECTED at redemption time.
func FuzzGuard(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9})
	f.Add([]byte{5, 5, 5, 0, 0, 0, 9, 9, 1, 2, 250, 128, 64, 32})

	hosts := []core.HostID{"h0", "h1", "h2"}
	levels := []core.Contract{contracts.PROTECTED, contracts.RESTARTABLE, contracts.CHECKPOINTABLE}

	f.Fuzz(func(t *testing.T, ops []byte) {
		v := newView()
		for _, h := range hosts {
			v.addHost(h)
		}
		budget := fakeBudget{}
		initialBudget := map[core.StepID]int{}
		preempted := map[core.StepID]int{}
		clk := clock.NewVirtual(t0)
		g := contracts.NewGuard(clk, v, budget, recorder.Nop{}, contracts.Capabilities{})

		var tickets []*contracts.Ticket
		nextStep := 0

		for i := 0; i < len(ops); i++ {
			op := ops[i]
			arg := byte(0)
			if i+1 < len(ops) {
				arg = ops[i+1]
				i++
			}
			host := hosts[int(arg)%len(hosts)]
			switch op % 6 {
			case 0: // place a step
				nextStep++
				s := core.Step{
					ID:       core.StepID(fmt.Sprintf("s%d", nextStep)),
					Contract: levels[int(arg)%len(levels)],
				}
				budget[s.ID] = int(arg) % 3
				initialBudget[s.ID] = budget[s.ID]
				v.place(host, s)
			case 1: // remove first step from a host (it finished)
				if ss := v.hosts[host]; len(ss) > 0 {
					v.hosts[host] = ss[1:]
				}
			case 2: // flip a step's contract in place (late inference update)
				if ss := v.hosts[host]; len(ss) > 0 {
					ss[0].Contract = levels[int(arg)%len(levels)]
				}
			case 3: // authorize termination
				if tk, err := g.AuthorizeHostTermination(host); err == nil {
					tickets = append(tickets, tk)
				}
			case 4: // authorize preemption of the first step on host
				if ss := v.hosts[host]; len(ss) > 0 {
					if tk, err := g.AuthorizePreemption(host, ss[0]); err == nil {
						tickets = append(tickets, tk)
					}
				}
			case 5: // redeem the oldest outstanding ticket, or advance time
				if len(tickets) == 0 {
					clk.Advance(time.Duration(arg) * time.Second)
					continue
				}
				tk := tickets[0]
				tickets = tickets[1:]
				r, err := g.Redeem(tk)
				if err != nil {
					continue
				}
				// I1: a granted receipt must be safe against the *current* world.
				for _, h := range hosts {
					if r.Covers(contracts.TerminateHost, h) {
						if n := len(v.StepsOn(h)); n != 0 {
							t.Fatalf("I1/N2 violated: terminate receipt for %s carrying %d steps", h, n)
						}
						if err := contracts.Spend(r, contracts.TerminateHost, h); err != nil {
							t.Fatalf("spend of fresh terminate receipt: %v", err)
						}
					}
					if r.Covers(contracts.PreemptStep, h) {
						for _, s := range v.StepsOn(h) {
							if s.ID == r.Step() && s.Contract == contracts.PROTECTED {
								t.Fatalf("I1/N2 violated: preempt receipt for PROTECTED step %s", s.ID)
							}
						}
						// Execute the preemption: kill-and-requeue consumes
						// one budget unit and removes the step from the host.
						if err := contracts.Spend(r, contracts.PreemptStep, h); err != nil {
							t.Fatalf("spend of fresh preempt receipt: %v", err)
						}
						id := r.Step()
						preempted[id]++
						if preempted[id] > initialBudget[id] {
							t.Fatalf("feature-7 budget violated: step %s preempted %d times with budget %d",
								id, preempted[id], initialBudget[id])
						}
						budget[id]--
						ss := v.hosts[h]
						for i, s := range ss {
							if s.ID == id {
								v.hosts[h] = append(ss[:i:i], ss[i+1:]...)
								break
							}
						}
					}
				}
				// A1: a spent receipt must be dead for every action/target.
				for _, h := range hosts {
					if r.Covers(contracts.TerminateHost, h) || r.Covers(contracts.PreemptStep, h) {
						t.Fatalf("A1 violated: receipt still live after spend")
					}
				}
			}
		}
	})
}
