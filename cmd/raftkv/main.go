// Command raftkv runs a node of the replicated key-value store and talks to a cluster.
//
//	raftkv serve   -id 1 -advertise host:8080 -data ./data1 -peers 1=host:8080,2=host2:8080,3=host3:8080
//	raftkv get     -addr host:8080 KEY
//	raftkv put     -addr host:8080 KEY VALUE
//	raftkv delete  -addr host:8080 KEY
//	raftkv cas     -addr host:8080 KEY EXPECT NEW      (EXPECT "-" means the key must not exist)
//	raftkv member  -addr host:8080 add 4 host4:8080 | remove 4
//	raftkv status  -addr host:8080
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/sandeep2194/raftkv/internal/client"
	"github.com/sandeep2194/raftkv/internal/server"
)

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "raftkv:", err)
		os.Exit(1)
	}
}

const usage = `usage: raftkv <command> [flags] [args]

commands:
  serve    run a node
  get      read a key (linearizable)
  put      set a key
  delete   remove a key
  cas      compare-and-swap: cas KEY EXPECT NEW  (EXPECT "-" = key must be absent)
  member   add ID HOST:PORT | remove ID
  status   show one node's view of the cluster`

func run(args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	cmd, rest := args[0], args[1:]
	if cmd == "serve" {
		return serve(rest, stderr)
	}
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fs.SetOutput(stderr)
	addr := fs.String("addr", "127.0.0.1:8080", "comma-separated node addresses; any one is enough")
	timeout := fs.Duration("timeout", 15*time.Second, "give up after this long")
	if err := fs.Parse(rest); err != nil {
		return err
	}
	cl, err := client.New(strings.Split(*addr, ","))
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	return clientCommand(ctx, cl, cmd, fs.Args(), *addr, stdout)
}

func need(args []string, n int, form string) error {
	if len(args) != n {
		return fmt.Errorf("usage: raftkv %s", form)
	}
	return nil
}

func clientCommand(ctx context.Context, cl *client.Client, cmd string, args []string, addr string, out io.Writer) error {
	switch cmd {
	case "get":
		if err := need(args, 1, "get [-addr A] KEY"); err != nil {
			return err
		}
		v, found, err := cl.Get(ctx, args[0])
		if err != nil {
			return err
		}
		if !found {
			return fmt.Errorf("key %q not found", args[0])
		}
		_, err = fmt.Fprintln(out, v)
		return err
	case "put":
		if err := need(args, 2, "put [-addr A] KEY VALUE"); err != nil {
			return err
		}
		return cl.Put(ctx, args[0], args[1])
	case "delete":
		if err := need(args, 1, "delete [-addr A] KEY"); err != nil {
			return err
		}
		existed, err := cl.Delete(ctx, args[0])
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(out, "existed: %t\n", existed)
		return err
	case "cas":
		if err := need(args, 3, "cas [-addr A] KEY EXPECT NEW"); err != nil {
			return err
		}
		var expect *string
		if args[1] != "-" {
			expect = &args[1]
		}
		swapped, cur, err := cl.CAS(ctx, args[0], expect, args[2])
		if err != nil {
			return err
		}
		if !swapped {
			return fmt.Errorf("not swapped: current value is %q", cur)
		}
		_, err = fmt.Fprintln(out, "swapped")
		return err
	case "member":
		return memberCommand(ctx, cl, args, out)
	case "status":
		st, err := cl.Status(ctx, strings.Split(addr, ",")[0])
		if err != nil {
			return err
		}
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(st)
	default:
		return fmt.Errorf("unknown command %q\n%s", cmd, usage)
	}
}

func memberCommand(ctx context.Context, cl *client.Client, args []string, out io.Writer) error {
	const form = "member [-addr A] add ID HOST:PORT | remove ID"
	if len(args) < 2 {
		return fmt.Errorf("usage: raftkv %s", form)
	}
	id, err := strconv.ParseUint(args[1], 10, 64)
	if err != nil || id == 0 {
		return fmt.Errorf("bad node id %q", args[1])
	}
	switch {
	case args[0] == "add" && len(args) == 3:
		err = cl.AddServer(ctx, id, args[2])
	case args[0] == "remove" && len(args) == 2:
		err = cl.RemoveServer(ctx, id)
	default:
		return fmt.Errorf("usage: raftkv %s", form)
	}
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, "ok")
	return err
}

func serve(args []string, stderr io.Writer) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(stderr)
	id := fs.Uint64("id", 0, "this node's id (non-zero, unique)")
	advertise := fs.String("advertise", "", "host:port other nodes and clients use to reach this node")
	listen := fs.String("listen", "", "address to bind (default: the advertised address)")
	dir := fs.String("data", "", "data directory (WAL and snapshots)")
	peers := fs.String("peers", "", "initial cluster, id=host:port,... including this node; omit to join an existing cluster")
	tick := fs.Duration("tick", 50*time.Millisecond, "length of one logical clock tick")
	electionTicks := fs.Int("election-ticks", 10, "election timeout in ticks (randomised up to twice this)")
	snapEvery := fs.Uint64("snapshot-every", 10000, "compact the log after this many applied entries")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg := server.Config{
		ID: *id, Advertise: *advertise, Listen: *listen, DataDir: *dir,
		TickInterval: *tick, ElectionTicks: *electionTicks, SnapshotEvery: *snapEvery,
		Logger: slog.New(slog.NewTextHandler(stderr, nil)),
	}
	if *peers != "" {
		m, err := parsePeers(*peers)
		if err != nil {
			return err
		}
		cfg.Peers = m
	}
	srv, err := server.New(cfg)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return srv.Run(ctx)
}

func parsePeers(s string) (map[uint64]string, error) {
	m := map[uint64]string{}
	for _, part := range strings.Split(s, ",") {
		idStr, addr, ok := strings.Cut(part, "=")
		id, err := strconv.ParseUint(idStr, 10, 64)
		if !ok || err != nil || id == 0 || addr == "" {
			return nil, fmt.Errorf("bad peer %q: want id=host:port", part)
		}
		if _, dup := m[id]; dup {
			return nil, fmt.Errorf("peer id %d listed twice", id)
		}
		m[id] = addr
	}
	return m, nil
}
