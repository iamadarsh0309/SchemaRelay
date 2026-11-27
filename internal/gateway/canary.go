package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"time"
)

type Trial struct {
	Tool    Tool      `json:"tool"`
	Percent uint32    `json:"percent"`
	Since   time.Time `json:"since"`
}

func (s *Snapshot) ToolFor(key string, p Identity) (Tool, bool) {
	tool, ok := s.Tools[key]
	if candidate, exists := s.Trials[key]; ok && exists {
		cohort := sha256.Sum256([]byte(tool.Service.Tenant + "\x00" + p.Subject))
		if binary.BigEndian.Uint32(cohort[:4])%100 < candidate.Percent {
			return candidate.Tool, true
		}
	}
	return tool, ok
}

type canaryEvidence struct {
	Calls     int
	Errors    int
	P99Millis float64
}

func evaluateTrial(control, trial canaryEvidence) string {
	if control.Calls < 1000 || trial.Calls < 1000 {
		return "hold"
	}
	baseRate := float64(control.Errors) / float64(control.Calls)
	trialRate := float64(trial.Errors) / float64(trial.Calls)
	if trialRate > baseRate+0.005 || trial.P99Millis > control.P99Millis+10 {
		return "rollback"
	}
	return "promote"
}

func (s *Store) canaryEvidence(ctx context.Context, t Tool, window time.Time) (canaryEvidence, error) {
	var evidence canaryEvidence
	err := s.pool.QueryRow(ctx, `SELECT COUNT(*),COUNT(*) FILTER (WHERE event->>'outcome' <> 'completed'),
		COALESCE(percentile_cont(0.99) WITHIN GROUP (ORDER BY (event->>'elapsedMillis')::float8),0)
		FROM gateway_audit WHERE event->>'action'='invoke' AND event->>'tenant'=$1 AND event->>'object'=$2
		AND event->>'digest'=$3 AND event ? 'elapsedMillis' AND (event->>'at')::timestamptz >= $4`,
		t.Service.Tenant, t.Name, t.Digest, window).Scan(&evidence.Calls, &evidence.Errors, &evidence.P99Millis)
	return evidence, err
}

func (c *Controller) advanceTrials(ctx context.Context) error {
	if c.Store.pool == nil {
		return nil
	}
	state, err := c.Store.Read(ctx)
	if err != nil {
		return err
	}
	now := time.Now()
	for id, trial := range state.Trials {
		tool, ok := state.Tools[id]
		if !ok || tool.State != "enabled" || state.Revoked[id] || !state.Reports[tool.Service.Key()].SourceAvailable ||
			now.Sub(trial.Since) < 15*time.Minute {
			continue
		}
		start := now.Add(-15 * time.Minute)
		baseline, err := c.Store.canaryEvidence(ctx, tool, start)
		if err != nil {
			return err
		}
		evidence, err := c.Store.canaryEvidence(ctx, trial.Tool, start)
		if err != nil {
			return err
		}
		decision := evaluateTrial(baseline, evidence)
		if decision == "hold" {
			continue
		}
		_, err = c.Store.Update(ctx, nil, c.Fence, Event{Tenant: tool.Service.Tenant, Object: tool.Name, Action: "canary", Outcome: decision}, func(next *State) error {
			current, ok := next.Trials[id]
			if !ok || current.Tool.Digest != trial.Tool.Digest || !current.Since.Equal(trial.Since) ||
				next.Tools[id].State != "enabled" || next.Revoked[id] {
				return ErrConflict
			}
			if decision == "rollback" {
				delete(next.Trials, id)
				if next.Rejected == nil {
					next.Rejected = make(map[string]string)
				}
				next.Rejected[id] = trial.Tool.Digest
			} else if current.Percent == 5 {
				current.Percent, current.Since = 25, now.UTC()
				next.Trials[id] = current
			} else {
				base := next.Tools[id]
				current.Tool.Deprecated, current.Tool.Sunset = base.Deprecated, base.Sunset
				next.Tools[id] = current.Tool
				delete(next.Trials, id)
			}
			return nil
		})
		if err != nil && err != ErrConflict {
			return err
		}
	}
	return nil
}
