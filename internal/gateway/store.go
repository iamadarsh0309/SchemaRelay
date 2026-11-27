package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Event struct {
	At            time.Time `json:"at"`
	Subject       string    `json:"subject,omitempty"`
	Tenant        string    `json:"tenant,omitempty"`
	Object        string    `json:"object,omitempty"`
	Action        string    `json:"action"`
	Outcome       string    `json:"outcome"`
	Trace         string    `json:"trace,omitempty"`
	Revision      uint64    `json:"revision,omitempty"`
	Digest        string    `json:"digest,omitempty"`
	ElapsedMillis *float64  `json:"elapsedMillis,omitempty"`
}

type Store struct {
	pool *pgxpool.Pool
	dir  string
	mu   sync.Mutex
	mem  State
	log  []Event
}

func OpenStore(ctx context.Context, dsn, dir string) (*Store, error) {
	s := &Store{dir: dir, mem: NewState()}
	if dsn == "" {
		if dir == "" {
			return s, nil
		}
		if err := os.MkdirAll(dir, 0700); err != nil {
			return nil, err
		}
		err := readJSON(filepath.Join(dir, "registry.json"), &s.mem)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		return s, nil
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	s.pool = pool
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Migrate(ctx context.Context) error {
	if s.pool == nil {
		return nil
	}
	_, err := s.pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS gateway_registry (id boolean PRIMARY KEY CHECK (id), state jsonb NOT NULL);
		CREATE TABLE IF NOT EXISTS gateway_publication (id boolean PRIMARY KEY CHECK (id), revision bigint NOT NULL, envelope jsonb NOT NULL);
		CREATE TABLE IF NOT EXISTS gateway_audit (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, event jsonb NOT NULL);
		CREATE TABLE IF NOT EXISTS gateway_jobs (id text PRIMARY KEY, status text NOT NULL, document jsonb NOT NULL, expires_at timestamptz NOT NULL, claim_until timestamptz);
		CREATE INDEX IF NOT EXISTS gateway_jobs_claim ON gateway_jobs (status,expires_at);
	`)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, "INSERT INTO gateway_registry (id, state) VALUES (true, $1) ON CONFLICT DO NOTHING", NewState())
	return err
}

func (s *Store) Close() {
	if s.pool != nil {
		s.pool.Close()
	}
}

func (s *Store) Read(ctx context.Context) (State, error) {
	if s.pool != nil {
		var state State
		err := s.pool.QueryRow(ctx, "SELECT state FROM gateway_registry WHERE id").Scan(&state)
		return state, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return copyState(s.mem), nil
}

func (s *Store) Update(ctx context.Context, expected, fence *uint64, event Event, change func(*State) error) (State, error) {
	if s.pool == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		next := copyState(s.mem)
		if err := advance(&next, expected, fence, change); err != nil {
			return State{}, err
		}
		event.Revision = next.Revision
		if err := s.localAppend(event); err != nil {
			return State{}, err
		}
		if s.dir != "" {
			if err := writeJSON(filepath.Join(s.dir, "registry.json"), next); err != nil {
				return State{}, err
			}
		}
		s.mem = next
		return copyState(next), nil
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return State{}, err
	}
	defer tx.Rollback(ctx)
	var next State
	if err = tx.QueryRow(ctx, "SELECT state FROM gateway_registry WHERE id FOR UPDATE").Scan(&next); err != nil {
		return State{}, err
	}
	if err = advance(&next, expected, fence, change); err != nil {
		return State{}, err
	}
	event.Revision = next.Revision
	if _, err = tx.Exec(ctx, "UPDATE gateway_registry SET state=$1 WHERE id", next); err != nil {
		return State{}, err
	}
	if _, err = tx.Exec(ctx, "INSERT INTO gateway_audit(event) VALUES($1)", timestamp(event)); err != nil {
		return State{}, err
	}
	return next, tx.Commit(ctx)
}

func advance(s *State, expected, fence *uint64, change func(*State) error) error {
	if (expected != nil && *expected != s.Revision) || (fence != nil && *fence != s.Fence) {
		return ErrConflict
	}
	if err := change(s); err != nil {
		return err
	}
	s.Revision++
	return nil
}

func (s *Store) Audit(ctx context.Context, e Event) error {
	if s.pool != nil {
		_, err := s.pool.Exec(ctx, "INSERT INTO gateway_audit(event) VALUES($1)", timestamp(e))
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.localAppend(e)
}

func timestamp(e Event) Event {
	if e.At.IsZero() {
		e.At = time.Now().UTC()
	}
	return e
}

func (s *Store) localAppend(e Event) error {
	e = timestamp(e)
	if s.dir != "" {
		file, err := os.OpenFile(filepath.Join(s.dir, "audit.jsonl"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
		if err != nil {
			return err
		}
		defer file.Close()
		if err := json.NewEncoder(file).Encode(e); err != nil {
			return err
		}
		if err := file.Sync(); err != nil {
			return err
		}
	}
	s.log = append(s.log, e)
	if len(s.log) > 4096 {
		s.log = s.log[len(s.log)-4096:]
	}
	return nil
}

func (s *Store) Events(ctx context.Context, tenant string, limit int) ([]Event, error) {
	events := make([]Event, 0, limit)
	if s.pool == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		for i := len(s.log) - 1; i >= 0 && len(events) < limit; i-- {
			if s.log[i].Tenant == tenant {
				events = append(events, s.log[i])
			}
		}
		return events, nil
	}
	rows, err := s.pool.Query(ctx, "SELECT event FROM gateway_audit WHERE event->>'tenant'=$1 ORDER BY id DESC LIMIT $2", tenant, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var event Event
		if err := rows.Scan(&event); err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	return events, rows.Err()
}

func (s *Store) Publish(ctx context.Context, revision uint64, fence *uint64, envelope Envelope) error {
	if s.pool != nil {
		action, err := s.pool.Exec(ctx, `INSERT INTO gateway_publication(id, revision, envelope)
			SELECT true,$1,$2::jsonb FROM gateway_registry WHERE id AND (state->>'revision')::bigint=$1
			AND ($3::bigint IS NULL OR (state->>'fence')::bigint=$3)
			ON CONFLICT (id) DO UPDATE SET revision=EXCLUDED.revision, envelope=EXCLUDED.envelope
			WHERE gateway_publication.revision <= EXCLUDED.revision`, revision, envelope, fence)
		if err == nil && action.RowsAffected() == 0 {
			return ErrConflict
		}
		return err
	}
	if s.dir != "" {
		return writeJSON(filepath.Join(s.dir, "snapshot.json"), envelope)
	}
	return nil
}

func (s *Store) Publication(ctx context.Context) (Envelope, error) {
	var e Envelope
	if s.pool != nil {
		err := s.pool.QueryRow(ctx, "SELECT envelope FROM gateway_publication WHERE id").Scan(&e)
		return e, err
	}
	err := readJSON(filepath.Join(s.dir, "snapshot.json"), &e)
	return e, err
}

func (s *Store) Denied(ctx context.Context, key string) (bool, error) {
	if s.pool == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.dir != "" {
			var state State
			if err := readJSON(filepath.Join(s.dir, "registry.json"), &state); err != nil {
				return true, err
			}
			return state.Revoked[key] || state.Tools[key].State == "quarantined", nil
		}
		return s.mem.Revoked[key] || s.mem.Tools[key].State == "quarantined", nil
	}
	var denied bool
	err := s.pool.QueryRow(ctx, `SELECT COALESCE((state->'revoked'->>$1)::boolean,false)
		OR COALESCE(state->'tools'->$1->>'state' = 'quarantined', false) FROM gateway_registry WHERE id`, key).Scan(&denied)
	return denied, err
}

func (s *Store) CacheGeneration(ctx context.Context, key string) (uint64, error) {
	if s.pool != nil {
		var epoch uint64
		err := s.pool.QueryRow(ctx, "SELECT COALESCE((state->'cacheEpoch'->>$1)::bigint,0) FROM gateway_registry WHERE id", key).Scan(&epoch)
		return epoch, err
	}
	if s.dir != "" {
		var state State
		if err := readJSON(filepath.Join(s.dir, "registry.json"), &state); err != nil {
			return 0, err
		}
		return state.CacheEpoch[key], nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mem.CacheEpoch[key], nil
}

func readJSON(path string, out any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, out)
}

func writeJSON(path string, value any) error {
	file, err := os.CreateTemp(filepath.Dir(path), ".gateway-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	defer file.Close()
	if err := json.NewEncoder(file).Encode(value); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Rename(file.Name(), path)
}
