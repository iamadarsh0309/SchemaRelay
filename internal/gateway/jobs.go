package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

const jobBudget = 5 * time.Minute
const jobRetention = time.Hour

type Job struct {
	ID        string          `json:"id"`
	Tenant    string          `json:"tenant"`
	Tool      string          `json:"tool"`
	Digest    string          `json:"digest"`
	Principal Identity        `json:"principal"`
	Args      json.RawMessage `json:"arguments,omitempty"`
	Deadline  time.Time       `json:"deadline"`
	Result    *Result         `json:"result,omitempty"`
	Status    string          `json:"-"`
}

func (e *Engine) StartJob(ctx context.Context, p Identity, tenant, name string, args map[string]any) Result {
	snap := e.Snapshots.Load(time.Now())
	if e.Store.pool == nil || snap == nil {
		return failure("gateway", "JOBS_UNAVAILABLE", false)
	}
	t, ok := snap.ToolFor(tenant+"/"+name, p)
	if !ok || !t.Service.Async || t.Shape != "unary" || !e.Visible(ctx, p, t) {
		return failure("gateway", "TOOL_UNAVAILABLE", false)
	}
	if out := e.Call(ctx, p, tenant, name, args, CallOptions{DryRun: true}); out.Code != "" {
		return out
	}
	raw, err := json.Marshal(args)
	if err != nil {
		return failure("gateway", "INVALID_ARGUMENT", false)
	}
	now := time.Now()
	deadline := now.Add(jobBudget)
	if !p.Expires.IsZero() && p.Expires.Before(deadline) {
		deadline = p.Expires
	}
	job := Job{ID: opaqueID(), Tenant: tenant, Tool: name, Digest: t.Digest, Principal: p, Args: raw, Deadline: deadline}
	tx, err := e.Store.pool.Begin(ctx)
	if err != nil {
		return failure("gateway", "JOBS_UNAVAILABLE", true)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "INSERT INTO gateway_jobs(id, status, document, expires_at) VALUES($1,'queued',$2,$3)", job.ID, job, now.Add(jobRetention)); err != nil {
		return failure("gateway", "JOBS_UNAVAILABLE", true)
	}
	event := timestamp(Event{Tenant: tenant, Subject: hash(p.Subject), Object: name, Action: "job", Outcome: "queued", Trace: job.ID})
	if _, err := tx.Exec(ctx, "INSERT INTO gateway_audit(event) VALUES($1)", event); err != nil || tx.Commit(ctx) != nil {
		return failure("gateway", "AUDIT_UNAVAILABLE", true)
	}
	return jobResult(job.ID, "queued", nil)
}

func jobResult(id, status string, result *Result) Result {
	out := map[string]any{"handle": id, "status": status, "resource": "mcp-gateway://jobs/" + id}
	if result != nil {
		out["result"] = result
	}
	return Result{Protocol: "gateway", Data: out}
}

func (e *Engine) JobAction(ctx context.Context, p Identity, tenant, id string, cancel bool) Result {
	if e.Store.pool == nil || len(id) != 32 {
		return failure("gateway", "HANDLE_UNAVAILABLE", false)
	}
	tx, err := e.Store.pool.Begin(ctx)
	if err != nil {
		return failure("gateway", "JOBS_UNAVAILABLE", true)
	}
	defer tx.Rollback(ctx)
	var job Job
	var status string
	err = tx.QueryRow(ctx, "SELECT status,document FROM gateway_jobs WHERE id=$1 AND expires_at>NOW() FOR UPDATE", id).Scan(&status, &job)
	if err != nil || job.Tenant != tenant || job.Principal.Subject != p.Subject {
		return failure("gateway", "HANDLE_UNAVAILABLE", false)
	}
	job.Status = status
	snap := e.Snapshots.Load(time.Now())
	if snap == nil {
		return failure("gateway", "SNAPSHOT_UNAVAILABLE", true)
	}
	if tool, ok := snap.ToolFor(tenant+"/"+job.Tool, p); !ok || !e.Visible(ctx, p, tool) || tool.Digest != job.Digest {
		return failure("gateway", "HANDLE_UNAVAILABLE", false)
	}
	if cancel && (job.Status == "queued" || job.Status == "running") {
		phase := "cancelling"
		if job.Status == "queued" {
			phase = "cancelled"
			job.Args = nil
		}
		if _, err := tx.Exec(ctx, "UPDATE gateway_jobs SET status=$2,document=$3 WHERE id=$1", id, phase, job); err != nil {
			return failure("gateway", "JOBS_UNAVAILABLE", true)
		}
		job.Status = phase
		event := timestamp(Event{Tenant: tenant, Subject: hash(p.Subject), Object: job.Tool, Action: "job-cancel", Outcome: phase, Trace: id})
		if _, err := tx.Exec(ctx, "INSERT INTO gateway_audit(event) VALUES($1)", event); err != nil {
			return failure("gateway", "AUDIT_UNAVAILABLE", true)
		}
	}
	if tx.Commit(ctx) != nil {
		return failure("gateway", "JOBS_UNAVAILABLE", true)
	}
	return jobResult(id, job.Status, job.Result)
}

func (e *Engine) RunJobs(ctx context.Context) {
	if e.Store.pool == nil {
		return
	}
	for range 4 {
		go func() {
			ticker := time.NewTicker(500 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					if e.Snapshots.Load(time.Now()) != nil {
						e.takeJob(ctx)
					}
				}
			}
		}()
	}
}

func (e *Engine) takeJob(ctx context.Context) {
	pool := e.Store.pool
	claim, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	_, _ = pool.Exec(claim, `UPDATE gateway_jobs SET status='interrupted', document=document-'arguments'
		WHERE status IN ('running','cancelling') AND claim_until < NOW()`)
	_, _ = pool.Exec(claim, "DELETE FROM gateway_jobs WHERE expires_at<NOW()")
	var job Job
	err := pool.QueryRow(claim, `UPDATE gateway_jobs q SET status='running',claim_until=NOW()+INTERVAL '6 minutes'
		WHERE q.id=(SELECT id FROM gateway_jobs WHERE status='queued' AND expires_at>NOW()
			ORDER BY expires_at LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING q.document`).Scan(&job)
	if err != nil {
		return
	}
	run, stop := context.WithDeadline(ctx, job.Deadline)
	defer stop()
	done := make(chan struct{})
	defer close(done)
	go func() {
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-run.Done():
				return
			case <-done:
				return
			case <-ticker.C:
				var status string
				err := pool.QueryRow(run, "SELECT status FROM gateway_jobs WHERE id=$1", job.ID).Scan(&status)
				if status == "cancelling" || errors.Is(err, pgx.ErrNoRows) {
					stop()
					return
				}
			}
		}
	}()
	out := failure("gateway", "JOB_REVALIDATION_FAILED", false)
	args, err := decodeArgs(job.Args)
	if err == nil && run.Err() == nil {
		out = e.Call(run, job.Principal, job.Tenant, job.Tool, args, CallOptions{Job: true, ExpectedDigest: job.Digest, Timeout: time.Until(job.Deadline), BypassCache: true})
	}
	finalize, end := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer end()
	phase := "completed"
	if out.Code != "" {
		phase = "failed"
	}
	job.Args, job.Result = nil, &out
	var finalStatus string
	if err := pool.QueryRow(finalize, `UPDATE gateway_jobs SET status=CASE WHEN status='cancelling' THEN 'cancelled' ELSE $2 END,
		document=CASE WHEN status='cancelling' THEN $3::jsonb-'result' ELSE $3::jsonb END
		WHERE id=$1 AND status IN ('running','cancelling') RETURNING status`, job.ID, phase, job).Scan(&finalStatus); err == nil {
		_ = e.Store.Audit(finalize, Event{Tenant: job.Tenant, Object: job.Tool, Action: "job", Outcome: finalStatus, Trace: job.ID})
	}
}
