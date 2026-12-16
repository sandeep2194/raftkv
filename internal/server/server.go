// Package server runs one raftkv node: it drives a replica from a clock and from peer messages over HTTP,
// and serves the client API. All replica access happens under one mutex; the replica's callbacks complete
// request channels and never block.
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/sandeep2194/raftkv/internal/api"
	"github.com/sandeep2194/raftkv/internal/kv"
	"github.com/sandeep2194/raftkv/internal/raft"
	"github.com/sandeep2194/raftkv/internal/replica"
	"github.com/sandeep2194/raftkv/internal/storage"
)

// Config configures a node.
type Config struct {
	ID        uint64
	Advertise string            // host:port other nodes and clients use to reach this node
	Listen    string            // address to bind; defaults to Advertise
	Listener  net.Listener      // overrides Listen (tests)
	DataDir   string            // WAL and snapshots
	Peers     map[uint64]string // initial cluster including this node; empty when joining an existing cluster

	TickInterval   time.Duration // default 50ms
	ElectionTicks  int           // default 10 (election timeout 0.5-1s)
	HeartbeatTicks int           // default 2
	SnapshotEvery  uint64        // default 10000 entries
	RequestTimeout time.Duration // how long a client request may wait for commit; default 5s
	NoSync         bool          // skip fsync (tests only)
	Logger         *slog.Logger
}

// Server is a running node.
type Server struct {
	cfg  Config
	log  *slog.Logger
	disk *storage.File
	http *http.Server
	ln   net.Listener
	peer *http.Client

	mu     sync.Mutex
	rep    *replica.Replica
	addrs  map[uint64]string
	out    map[uint64]chan raft.Message
	failed error

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// New opens the node's storage and builds the server; call Run to start it.
func New(cfg Config) (*Server, error) {
	if cfg.ID == 0 || cfg.Advertise == "" || cfg.DataDir == "" {
		return nil, errors.New("server: id, advertise address and data dir are required")
	}
	if cfg.TickInterval == 0 {
		cfg.TickInterval = 50 * time.Millisecond
	}
	if cfg.SnapshotEvery == 0 {
		cfg.SnapshotEvery = 10000
	}
	if cfg.RequestTimeout == 0 {
		cfg.RequestTimeout = 5 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	var boot *raft.Membership
	if len(cfg.Peers) > 0 {
		if cfg.Peers[cfg.ID] != cfg.Advertise {
			return nil, fmt.Errorf("server: peers must list this node (%d) at its advertised address %q", cfg.ID, cfg.Advertise)
		}
		boot = &raft.Membership{Voters: cfg.Peers}
	}
	disk, err := storage.Open(cfg.DataDir, storage.Options{NoSync: cfg.NoSync})
	if err != nil {
		return nil, err
	}
	node, err := raft.New(raft.Options{
		ID: cfg.ID, Addr: cfg.Advertise, Storage: disk, Bootstrap: boot,
		ElectionTicks: cfg.ElectionTicks, HeartbeatTicks: cfg.HeartbeatTicks,
		Rand: rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), cfg.ID)), // distinct election timeouts per run
	})
	if err != nil {
		return nil, errors.Join(err, disk.Close())
	}
	s := &Server{
		cfg: cfg, log: cfg.Logger, disk: disk,
		peer:  &http.Client{Timeout: 2 * time.Second},
		addrs: map[uint64]string{}, out: map[uint64]chan raft.Message{},
	}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.rep, err = replica.New(replica.Options{Node: node, Store: kv.New(), Send: s.enqueue, SnapshotEvery: cfg.SnapshotEvery})
	if err != nil {
		s.cancel()
		return nil, errors.Join(err, disk.Close())
	}
	s.learnAddrs()
	return s, nil
}

// Addr returns the address the server listens on (after Run has started).
func (s *Server) Addr() string {
	if s.ln == nil {
		return ""
	}
	return s.ln.Addr().String()
}

// Run serves until ctx is cancelled or the node fails; it returns the failure, if any.
func (s *Server) Run(ctx context.Context) error {
	stopOnParent := context.AfterFunc(ctx, s.cancel)
	defer stopOnParent()
	defer s.cancel()
	ln := s.cfg.Listener
	if ln == nil {
		addr := s.cfg.Listen
		if addr == "" {
			addr = s.cfg.Advertise
		}
		var err error
		if ln, err = (&net.ListenConfig{}).Listen(ctx, "tcp", addr); err != nil {
			return errors.Join(fmt.Errorf("server: listen: %w", err), s.disk.Close())
		}
	}
	s.ln = ln
	s.http = &http.Server{Handler: s.routes(), ReadHeaderTimeout: 5 * time.Second, BaseContext: func(net.Listener) context.Context { return s.ctx }}

	s.wg.Go(s.tickLoop)
	serveErr := make(chan error, 1)
	s.wg.Go(func() { serveErr <- s.http.Serve(ln) })
	s.log.Info("node started", "id", s.cfg.ID, "addr", ln.Addr().String())

	var err error
	select {
	case <-s.ctx.Done():
	case err = <-serveErr:
	}
	s.cancel()
	shutdownCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer stop()
	if shutdownErr := s.http.Shutdown(shutdownCtx); shutdownErr != nil {
		// Connections that never sent a request count as active for a while; cut them rather than wait.
		err = errors.Join(err, s.http.Close())
	}
	s.wg.Wait()
	err = errors.Join(err, s.disk.Close())
	s.mu.Lock()
	err = errors.Join(err, s.failed)
	s.mu.Unlock()
	if errors.Is(err, http.ErrServerClosed) {
		err = nil
	}
	return err
}

func (s *Server) tickLoop() {
	t := time.NewTicker(s.cfg.TickInterval)
	defer t.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-t.C:
			s.mu.Lock()
			err := s.rep.Tick()
			s.afterStep(err)
			s.mu.Unlock()
		}
	}
}

// afterStep (mu held) records a fatal node error and refreshes the address book.
func (s *Server) afterStep(err error) {
	if err != nil && s.failed == nil {
		s.failed = err
		s.log.Error("node failed; shutting down", "err", err)
		s.cancel()
	}
	s.learnAddrs()
}

func (s *Server) learnAddrs() {
	for id, a := range s.rep.Status().Membership.Voters {
		s.addrs[id] = a
	}
}

// ---- peer transport ----

// enqueue (mu held, called from the replica) hands messages to per-peer sender goroutines without blocking.
func (s *Server) enqueue(ms []raft.Message) {
	for _, m := range ms {
		ch, ok := s.out[m.To]
		if !ok {
			ch = make(chan raft.Message, 256)
			s.out[m.To] = ch
			to := m.To
			s.wg.Go(func() { s.sendLoop(to, ch) })
		}
		select {
		case ch <- m:
		default: // the peer is slow or down; Raft tolerates lost messages
		}
	}
}

func (s *Server) sendLoop(to uint64, ch <-chan raft.Message) {
	for {
		select {
		case <-s.ctx.Done():
			return
		case m := <-ch:
			s.mu.Lock()
			addr := s.addrs[to]
			s.mu.Unlock()
			if addr == "" {
				continue
			}
			if err := s.post(addr, m); err != nil {
				s.log.Debug("send failed", "to", to, "type", m.Type, "err", err)
			}
		}
	}
}

func (s *Server) post(addr string, m raft.Message) error {
	body, err := json.Marshal(m)
	if err != nil {
		return fmt.Errorf("encode message: %w", err)
	}
	ctx, cancel := context.WithTimeout(s.ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+"/raft/message", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}
	resp, err := s.peer.Do(req)
	if err != nil {
		return fmt.Errorf("post: %w", err)
	}
	defer resp.Body.Close() //nolint:errcheck // nothing to do about a failed close of a drained body
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		return fmt.Errorf("drain: %w", err)
	}
	return nil
}

func (s *Server) handleRaft(w http.ResponseWriter, r *http.Request) {
	var m raft.Message
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 256<<20)).Decode(&m); err != nil {
		writeError(w, http.StatusBadRequest, "bad message: "+err.Error(), false)
		return
	}
	s.mu.Lock()
	if m.FromAddr != "" && m.From != 0 {
		s.addrs[m.From] = m.FromAddr
	}
	err := s.rep.Step(m)
	s.afterStep(err)
	s.mu.Unlock()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error(), false)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// ---- client API ----

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /raft/message", s.handleRaft)
	mux.HandleFunc("GET /kv/{key...}", s.handleGet)
	mux.HandleFunc("PUT /kv/{key...}", s.handlePut)
	mux.HandleFunc("DELETE /kv/{key...}", s.handleDelete)
	mux.HandleFunc("POST /members", s.handleMembers)
	mux.HandleFunc("GET /status", s.handleStatus)
	return mux
}

type outcome struct {
	res kv.Result
	err error
}

// await waits for a replica callback and turns its error into an HTTP answer; it returns false when it has
// already answered.
func (s *Server) await(w http.ResponseWriter, r *http.Request, ch <-chan outcome) (kv.Result, bool) {
	timer := time.NewTimer(s.cfg.RequestTimeout)
	defer timer.Stop()
	select {
	case o := <-ch:
		if o.err == nil {
			return o.res, true
		}
		s.answerError(w, r, o.err)
	case <-timer.C:
		writeError(w, http.StatusServiceUnavailable, "timed out waiting for the cluster to commit; the write may or may not have been applied", true)
	case <-r.Context().Done():
		writeError(w, http.StatusServiceUnavailable, "request cancelled", true)
	}
	return kv.Result{}, false
}

func (s *Server) answerError(w http.ResponseWriter, r *http.Request, err error) {
	var nl *raft.NotLeaderError
	switch {
	case errors.As(err, &nl):
		s.redirect(w, r, nl.Leader)
	case errors.Is(err, raft.ErrConfigChange):
		writeError(w, http.StatusConflict, err.Error(), false)
	case errors.Is(err, replica.ErrOverwritten), errors.Is(err, replica.ErrIndeterminate), errors.Is(err, raft.ErrLeadershipLost):
		writeError(w, http.StatusServiceUnavailable, err.Error(), true)
	default:
		writeError(w, http.StatusInternalServerError, err.Error(), false)
	}
}

func (s *Server) redirect(w http.ResponseWriter, r *http.Request, leader uint64) {
	s.mu.Lock()
	if leader == 0 {
		leader = s.rep.Status().Leader
	}
	addr := s.addrs[leader]
	s.mu.Unlock()
	if leader == 0 || addr == "" || leader == s.cfg.ID {
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, "no leader elected yet", true)
		return
	}
	w.Header().Set(api.HeaderLeader, fmt.Sprint(leader))
	http.Redirect(w, r, "http://"+addr+r.URL.RequestURI(), http.StatusTemporaryRedirect)
}

func validKey(w http.ResponseWriter, key string) bool {
	if key == "" || len(key) > api.MaxKeyBytes {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("key must be 1-%d bytes", api.MaxKeyBytes), false)
		return false
	}
	return true
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if !validKey(w, key) {
		return
	}
	ch := make(chan outcome, 1)
	s.mu.Lock()
	err := s.rep.Read(key, func(res kv.Result, err error) { ch <- outcome{res, err} })
	s.afterStep(err)
	s.mu.Unlock()
	res, ok := s.await(w, r, ch)
	if !ok {
		return
	}
	status := http.StatusOK
	if !res.Found {
		status = http.StatusNotFound
	}
	writeJSON(w, status, api.GetResponse{Found: res.Found, Value: res.Value})
}

func (s *Server) submit(w http.ResponseWriter, r *http.Request, cmd kv.Command) (kv.Result, bool) {
	cmd.ClientID = r.Header.Get(api.HeaderClientID)
	if cmd.ClientID != "" {
		if _, err := fmt.Sscanf(r.Header.Get(api.HeaderSeq), "%d", &cmd.Seq); err != nil || cmd.Seq == 0 {
			writeError(w, http.StatusBadRequest, api.HeaderSeq+" must be a positive integer when "+api.HeaderClientID+" is set", false)
			return kv.Result{}, false
		}
	}
	ch := make(chan outcome, 1)
	s.mu.Lock()
	err := s.rep.Submit(cmd, func(res kv.Result, err error) { ch <- outcome{res, err} })
	s.afterStep(err)
	s.mu.Unlock()
	return s.await(w, r, ch)
}

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if !validKey(w, key) {
		return
	}
	value, err := io.ReadAll(http.MaxBytesReader(w, r.Body, api.MaxValueBytes))
	if err != nil {
		writeError(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("value must be at most %d bytes", api.MaxValueBytes), false)
		return
	}
	q := r.URL.Query()
	cmd := kv.Command{Op: kv.OpPut, Key: key, Value: string(value)}
	cas := q.Has("expect") || q.Has("absent")
	if q.Has("expect") && q.Has("absent") {
		writeError(w, http.StatusBadRequest, "use either expect or absent, not both", false)
		return
	}
	if cas {
		cmd.Op = kv.OpCAS
		if q.Has("expect") {
			e := q.Get("expect")
			cmd.Expect = &e
		}
	}
	res, ok := s.submit(w, r, cmd)
	if !ok {
		return
	}
	if !cas {
		writeJSON(w, http.StatusOK, api.PutResponse{OK: true})
		return
	}
	status := http.StatusOK
	if !res.Swapped {
		status = http.StatusConflict
	}
	writeJSON(w, status, api.CASResponse{Swapped: res.Swapped, Found: res.Found, Value: res.Value})
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if !validKey(w, key) {
		return
	}
	res, ok := s.submit(w, r, kv.Command{Op: kv.OpDelete, Key: key})
	if !ok {
		return
	}
	writeJSON(w, http.StatusOK, api.DeleteResponse{Existed: res.Found})
}

func (s *Server) handleMembers(w http.ResponseWriter, r *http.Request) {
	var req api.MemberRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "bad request: "+err.Error(), false)
		return
	}
	if req.ID == 0 {
		writeError(w, http.StatusBadRequest, "id must be non-zero", false)
		return
	}
	s.mu.Lock()
	next := s.rep.Status().Membership.Clone()
	s.mu.Unlock()
	switch req.Op {
	case "add":
		if req.Addr == "" || strings.ContainsAny(req.Addr, "/ ") {
			writeError(w, http.StatusBadRequest, "add needs addr as host:port", false)
			return
		}
		next.Voters[req.ID] = req.Addr
	case "remove":
		delete(next.Voters, req.ID)
	default:
		writeError(w, http.StatusBadRequest, `op must be "add" or "remove"`, false)
		return
	}
	done := make(chan outcome, 1)
	s.mu.Lock()
	err := s.rep.ChangeMembership(next, func(err error) { done <- outcome{err: err} })
	s.afterStep(err)
	s.mu.Unlock()
	if _, ok := s.await(w, r, done); ok {
		writeJSON(w, http.StatusOK, api.PutResponse{OK: true})
	}
}

func (s *Server) handleStatus(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	st := s.rep.Status()
	resp := api.StatusResponse{Raft: st, Addr: s.cfg.Advertise, LeaderAddr: s.addrs[st.Leader], Role: string(st.State)}
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, resp)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v) // the client may have gone away; there is no one to tell
}

func writeError(w http.ResponseWriter, status int, msg string, retry bool) {
	writeJSON(w, status, api.ErrorResponse{Error: msg, Retry: retry})
}
