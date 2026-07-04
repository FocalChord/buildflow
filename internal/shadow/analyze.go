package shadow

import (
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"github.com/FocalChord/buildflow/internal/recorder"
)

// NodeChurn compares drain churn on one node: how often each actor changed
// its mind. The class of production episode that motivates this — one
// node tainted and untainted over a dozen times in a single shift — is
// exactly what the hysteresis design (N3) exists to prevent.
type NodeChurn struct {
	Node              string `json:"node"`
	IncumbentTaints   int    `json:"incumbent_taints"`
	IncumbentUntaints int    `json:"incumbent_untaints"`
	ShadowTaints      int    `json:"shadow_taints"`
	ShadowUntaints    int    `json:"shadow_untaints"`
}

func (n NodeChurn) incumbentFlips() int { return n.IncumbentTaints + n.IncumbentUntaints }
func (n NodeChurn) shadowFlips() int    { return n.ShadowTaints + n.ShadowUntaints }

// Analysis is the shadow run's verdict: both actors' behavior from one
// ledger.
type Analysis struct {
	From  time.Time `json:"from,omitzero"`
	Until time.Time `json:"until,omitzero"`

	// Would-be Buildflow actions (deduplicated intents; Repeats folded in).
	WouldOrders       int `json:"would_orders"`
	WouldHostsOrdered int `json:"would_hosts_ordered"`
	WouldTerminations int `json:"would_terminations"`
	WouldStops        int `json:"would_stops"`
	WouldTaints       int `json:"would_taints"`
	WouldUntaints     int `json:"would_untaints"`
	WouldPlacements   int `json:"would_placements"`

	// Observed incumbent (Escalator) behavior over the same window.
	IncumbentTaints   int `json:"incumbent_taints"`
	IncumbentUntaints int `json:"incumbent_untaints"`
	NodesJoined       int `json:"nodes_joined"`
	NodesDeleted      int `json:"nodes_deleted"`

	// Churn: nodes ranked by taint/untaint flip-flops, both actors.
	TopChurn []NodeChurn `json:"top_churn,omitempty"`

	// Real vs shadow time-to-start (ms): real is pod creation→start under
	// the incumbent; shadow is queue→placement under Buildflow's decisions
	// (optimistic — shadow placements actuate instantly on warm capacity,
	// so compare shapes and tails, not absolutes).
	RealP95StartMS   int64 `json:"real_p95_start_ms"`
	ShadowP95StartMS int64 `json:"shadow_p95_start_ms"`
	RealStarts       int   `json:"real_starts"`
	ShadowStarts     int   `json:"shadow_starts"`

	// Capacity posture: Buildflow's target vs the real fleet, sampled from
	// every decision record. Positive delta = Buildflow wanted more.
	AvgTargetMinusReal float64 `json:"avg_target_minus_real"`
	MaxTargetMinusReal int     `json:"max_target_minus_real"`
	MinTargetMinusReal int     `json:"min_target_minus_real"`
	DecisionSamples    int     `json:"decision_samples"`

	SuppressedMutationRecords int `json:"suppressed_mutation_records"`
}

// Analyze reads a shadow run's flight ledger and computes the comparison.
func Analyze(r io.Reader) (*Analysis, error) {
	records, err := recorder.NewReader(r).All()
	if err != nil {
		return nil, fmt.Errorf("shadow: analyze: %w", err)
	}
	a := &Analysis{}
	churn := map[string]*NodeChurn{}
	touch := func(node string) *NodeChurn {
		nc, ok := churn[node]
		if !ok {
			nc = &NodeChurn{Node: node}
			churn[node] = nc
		}
		return nc
	}
	var realWaits, shadowWaits []int64
	var deltaSum float64
	first := true

	for _, rec := range records {
		if a.From.IsZero() || rec.TS.Before(a.From) {
			a.From = rec.TS
		}
		if rec.TS.After(a.Until) {
			a.Until = rec.TS
		}
		switch rec.Kind {
		case recorder.KindShadowIntent:
			var in Intent
			if err := json.Unmarshal(rec.Payload, &in); err != nil {
				continue
			}
			n := 1 + in.Repeats
			a.SuppressedMutationRecords += n
			switch in.Action {
			case "place-order":
				a.WouldOrders += n
				if q, ok := in.Detail["quantity"].(float64); ok {
					a.WouldHostsOrdered += int(q) * n
				}
			case "terminate-host":
				a.WouldTerminations += n
			case "stop-host":
				a.WouldStops += n
			case "taint":
				a.WouldTaints += n
				touch(in.Host).ShadowTaints += n
			case "untaint":
				a.WouldUntaints += n
				touch(in.Host).ShadowUntaints += n
			case "start-step":
				a.WouldPlacements += n
			}
		case recorder.KindShadowObserved:
			var ob Observation
			if err := json.Unmarshal(rec.Payload, &ob); err != nil {
				continue
			}
			switch ob.Event {
			case "escalator-taint":
				a.IncumbentTaints++
				touch(ob.Node).IncumbentTaints++
			case "escalator-untaint":
				a.IncumbentUntaints++
				touch(ob.Node).IncumbentUntaints++
			case "node-joined":
				a.NodesJoined++
			case "node-deleted":
				a.NodesDeleted++
			case "pod-started":
				a.RealStarts++
				realWaits = append(realWaits, ob.WaitMS)
			}
		case recorder.KindSLOSample:
			var p struct {
				WaitMS int64 `json:"wait_ms"`
			}
			if err := json.Unmarshal(rec.Payload, &p); err == nil {
				a.ShadowStarts++
				shadowWaits = append(shadowWaits, p.WaitMS)
			}
		case recorder.KindDecision:
			var p struct {
				Target  int `json:"target"`
				Running int `json:"running"`
			}
			if err := json.Unmarshal(rec.Payload, &p); err == nil {
				delta := p.Target - p.Running
				deltaSum += float64(delta)
				a.DecisionSamples++
				if first || delta > a.MaxTargetMinusReal {
					a.MaxTargetMinusReal = delta
				}
				if first || delta < a.MinTargetMinusReal {
					a.MinTargetMinusReal = delta
				}
				first = false
			}
		}
	}
	if a.DecisionSamples > 0 {
		a.AvgTargetMinusReal = deltaSum / float64(a.DecisionSamples)
	}
	a.RealP95StartMS = p95Int64(realWaits)
	a.ShadowP95StartMS = p95Int64(shadowWaits)

	nodes := make([]*NodeChurn, 0, len(churn))
	for _, nc := range churn {
		nodes = append(nodes, nc)
	}
	sort.Slice(nodes, func(i, j int) bool {
		fi, fj := nodes[i].incumbentFlips()+nodes[i].shadowFlips(), nodes[j].incumbentFlips()+nodes[j].shadowFlips()
		if fi != fj {
			return fi > fj
		}
		return nodes[i].Node < nodes[j].Node
	})
	if len(nodes) > 10 {
		nodes = nodes[:10]
	}
	for _, nc := range nodes {
		if nc.incumbentFlips()+nc.shadowFlips() > 0 {
			a.TopChurn = append(a.TopChurn, *nc)
		}
	}
	return a, nil
}

// Render writes the human-readable comparison.
func (a *Analysis) Render(w io.Writer) {
	span := a.Until.Sub(a.From).Truncate(time.Second)
	p := func(format string, args ...any) { _, _ = fmt.Fprintf(w, format, args...) }
	p("SHADOW ANALYSIS — %s window (%s → %s)\n", span, a.From.Format(time.RFC3339), a.Until.Format(time.RFC3339))
	p("%s\n\n", strings.Repeat("=", 64))
	p("Buildflow would have:\n")
	p("  placed %d capacity orders (%d hosts asked)\n", a.WouldOrders, a.WouldHostsOrdered)
	p("  tainted %d, untainted %d (drain churn: %d flips)\n", a.WouldTaints, a.WouldUntaints, a.WouldTaints+a.WouldUntaints)
	p("  terminated %d hosts, stopped %d for warm resume\n", a.WouldTerminations, a.WouldStops)
	p("  placed %d steps onto warm capacity\n\n", a.WouldPlacements)
	p("The incumbent (Escalator) actually:\n")
	p("  tainted %d, untainted %d (drain churn: %d flips)\n", a.IncumbentTaints, a.IncumbentUntaints, a.IncumbentTaints+a.IncumbentUntaints)
	p("  fleet turnover: %d nodes joined, %d deleted\n\n", a.NodesJoined, a.NodesDeleted)
	if len(a.TopChurn) > 0 {
		p("Highest-churn nodes (taints+untaints, incumbent vs shadow):\n")
		for _, nc := range a.TopChurn {
			p("  %-42s incumbent %2d+%-2d   buildflow %2d+%-2d\n",
				nc.Node, nc.IncumbentTaints, nc.IncumbentUntaints, nc.ShadowTaints, nc.ShadowUntaints)
		}
		p("\n")
	}
	p("Time-to-start (p95): real %s under incumbent, %s under shadow placement\n",
		time.Duration(a.RealP95StartMS)*time.Millisecond, time.Duration(a.ShadowP95StartMS)*time.Millisecond)
	p("  (%d real starts, %d shadow placements; shadow assumes instant claim\n   on warm capacity — compare shapes, not absolutes)\n\n", a.RealStarts, a.ShadowStarts)
	p("Capacity posture (Buildflow target − real fleet, per decision tick):\n")
	p("  avg %+.1f hosts, range [%+d, %+d] over %d decisions\n",
		a.AvgTargetMinusReal, a.MinTargetMinusReal, a.MaxTargetMinusReal, a.DecisionSamples)
	p("\n%d provider/cluster mutations were suppressed; zero actions were taken (N5).\n", a.SuppressedMutationRecords)
}

func p95Int64(xs []int64) int64 {
	if len(xs) == 0 {
		return 0
	}
	sorted := make([]int64, len(xs))
	copy(sorted, xs)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := (95*len(sorted)+99)/100 - 1
	if idx < 0 {
		idx = 0
	}
	return sorted[idx]
}
