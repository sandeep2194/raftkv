package server

import (
	"context"
	"net"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/sandeep2194/raftkv/internal/client"
)

type node struct {
	id     uint64
	addr   string
	dir    string
	cancel context.CancelFunc
	done   chan error
}

type cluster struct {
	t     *testing.T
	peers map[uint64]string
	nodes map[uint64]*node
}

func listen(t *testing.T, addr string) net.Listener {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	return ln
}

func newCluster(t *testing.T, n int) *cluster {
	t.Helper()
	c := &cluster{t: t, peers: map[uint64]string{}, nodes: map[uint64]*node{}}
	lns := map[uint64]net.Listener{}
	for id := uint64(1); id <= uint64(n); id++ {
		lns[id] = listen(t, "127.0.0.1:0")
		c.peers[id] = lns[id].Addr().String()
	}
	for id := uint64(1); id <= uint64(n); id++ {
		c.nodes[id] = &node{id: id, addr: c.peers[id], dir: filepath.Join(t.TempDir(), "data")}
		c.start(id, lns[id], c.peers)
	}
	t.Cleanup(func() {
		for id := range c.nodes {
			c.stop(id)
		}
	})
	return c
}

func (c *cluster) start(id uint64, ln net.Listener, peers map[uint64]string) {
	c.t.Helper()
	n := c.nodes[id]
	srv, err := New(Config{
		ID: id, Advertise: n.addr, Listener: ln, DataDir: n.dir, Peers: peers,
		TickInterval: 10 * time.Millisecond, ElectionTicks: 10, SnapshotEvery: 20, NoSync: true,
		RequestTimeout: 3 * time.Second,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	n.cancel, n.done = cancel, make(chan error, 1)
	go func() { n.done <- srv.Run(ctx) }()
}

func (c *cluster) stop(id uint64) {
	n := c.nodes[id]
	if n.cancel == nil {
		return
	}
	n.cancel()
	if err := <-n.done; err != nil {
		c.t.Errorf("node %d: %v", id, err)
	}
	n.cancel = nil
}

func (c *cluster) restart(id uint64, peers map[uint64]string) {
	c.stop(id)
	c.start(id, listen(c.t, c.nodes[id].addr), peers)
}

func (c *cluster) addrs() []string {
	var out []string
	for id := uint64(1); id <= uint64(len(c.nodes)); id++ {
		out = append(out, c.nodes[id].addr)
	}
	return out
}

func (c *cluster) client() *client.Client {
	c.t.Helper()
	cl, err := client.New(c.addrs())
	if err != nil {
		c.t.Fatal(err)
	}
	return cl
}

func ctxTimeout(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestKeyValueOperations(t *testing.T) {
	c := newCluster(t, 3)
	cl, ctx := c.client(), ctxTimeout(t)

	if err := cl.Put(ctx, "greeting", "hello"); err != nil {
		t.Fatal(err)
	}
	if v, found, err := cl.Get(ctx, "greeting"); err != nil || !found || v != "hello" {
		t.Fatalf("get: %q %v %v", v, found, err)
	}
	if _, found, err := cl.Get(ctx, "missing"); err != nil || found {
		t.Fatalf("get of a missing key: found=%v err=%v", found, err)
	}
	old := "hello"
	if swapped, _, err := cl.CAS(ctx, "greeting", &old, "hi"); err != nil || !swapped {
		t.Fatalf("cas with the right value: %v %v", swapped, err)
	}
	if swapped, cur, err := cl.CAS(ctx, "greeting", &old, "again"); err != nil || swapped || cur != "hi" {
		t.Fatalf("cas with a stale value must fail and report the current one: %v %q %v", swapped, cur, err)
	}
	if swapped, _, err := cl.CAS(ctx, "fresh", nil, "x"); err != nil || !swapped {
		t.Fatalf("cas on an absent key: %v %v", swapped, err)
	}
	if existed, err := cl.Delete(ctx, "greeting"); err != nil || !existed {
		t.Fatalf("delete: %v %v", existed, err)
	}
	if _, found, err := cl.Get(ctx, "greeting"); err != nil || found {
		t.Fatalf("deleted key still readable: found=%v err=%v", found, err)
	}
}

func TestFollowerRedirectsToLeader(t *testing.T) {
	c := newCluster(t, 3)
	cl, ctx := c.client(), ctxTimeout(t)
	if err := cl.Put(ctx, "k", "v"); err != nil { // forces an election to complete
		t.Fatal(err)
	}
	raw := &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	redirected := 0
	for _, addr := range c.addrs() {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/kv/k", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := raw.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if err := resp.Body.Close(); err != nil {
			t.Fatal(err)
		}
		switch resp.StatusCode {
		case http.StatusOK:
		case http.StatusTemporaryRedirect:
			redirected++
			if resp.Header.Get("Location") == "" {
				t.Fatal("redirect without a Location")
			}
		default:
			t.Fatalf("%s answered %d", addr, resp.StatusCode)
		}
	}
	if redirected != 2 {
		t.Fatalf("%d followers redirected, want 2", redirected)
	}
}

func TestSurvivesLeaderLossAndRestart(t *testing.T) {
	c := newCluster(t, 3)
	cl, ctx := c.client(), ctxTimeout(t)
	for i := 0; i < 30; i++ { // enough to cross the snapshot threshold of 20
		if err := cl.Put(ctx, "n", string(rune('a'+i%26))); err != nil {
			t.Fatal(err)
		}
	}
	var leader uint64
	for id, n := range c.nodes {
		if st, err := cl.Status(ctx, n.addr); err == nil && st.Role == "leader" {
			leader = id
		}
	}
	if leader == 0 {
		t.Fatal("no leader found")
	}
	c.stop(leader)
	if err := cl.Put(ctx, "after", "failover"); err != nil {
		t.Fatalf("write after the leader died: %v", err)
	}
	c.restart(leader, c.peers)
	eventually(t, "the restarted node to catch up", func() bool {
		st, err := cl.Status(ctx, c.nodes[leader].addr)
		return err == nil && st.Raft.Commit >= 32 && st.Raft.Applied == st.Raft.Commit
	})
	if v, found, err := cl.Get(ctx, "after"); err != nil || !found || v != "failover" {
		t.Fatalf("write lost across failover: %q %v %v", v, found, err)
	}
}

func TestWholeClusterRestartKeepsData(t *testing.T) {
	c := newCluster(t, 3)
	cl, ctx := c.client(), ctxTimeout(t)
	if err := cl.Put(ctx, "durable", "yes"); err != nil {
		t.Fatal(err)
	}
	for id := range c.nodes {
		c.stop(id)
	}
	for id := range c.nodes {
		c.restart(id, nil)
	}
	cl2 := c.client()
	if v, found, err := cl2.Get(ctx, "durable"); err != nil || !found || v != "yes" {
		t.Fatalf("data lost across a full restart: %q %v %v", v, found, err)
	}
}

func TestAddAndRemoveServer(t *testing.T) {
	c := newCluster(t, 3)
	cl, ctx := c.client(), ctxTimeout(t)
	if err := cl.Put(ctx, "before", "join"); err != nil {
		t.Fatal(err)
	}
	ln := listen(t, "127.0.0.1:0")
	c.nodes[4] = &node{id: 4, addr: ln.Addr().String(), dir: filepath.Join(t.TempDir(), "data")}
	c.start(4, ln, nil) // no peers: it waits to be added
	if err := cl.AddServer(ctx, 4, c.nodes[4].addr); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the new server to catch up", func() bool {
		st, err := cl.Status(ctx, c.nodes[4].addr)
		return err == nil && st.Raft.Applied >= 3 && len(st.Raft.Membership.Voters) == 4
	})
	if err := cl.RemoveServer(ctx, 4); err != nil {
		t.Fatal(err)
	}
	if err := cl.Put(ctx, "after", "remove"); err != nil {
		t.Fatalf("cluster stopped taking writes after removing a server: %v", err)
	}
}
