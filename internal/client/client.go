// Package client is the Go client: it follows redirects to the leader, retries across nodes, and tags every
// write with a (client id, sequence number) pair that stays the same across retries, so the cluster applies
// each write exactly once even when an answer is lost.
package client

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/sandeep2194/raftkv/internal/api"
)

// Client talks to a raftkv cluster. Safe for concurrent use; writes are numbered in the order they are issued.
type Client struct {
	endpoints []string
	id        string
	http      *http.Client

	mu     sync.Mutex
	seq    uint64
	leader string // last address that served us as leader
}

// New returns a client for the given node addresses (host:port). Any one of them is enough to start.
func New(endpoints []string) (*Client, error) {
	if len(endpoints) == 0 {
		return nil, errors.New("client: at least one endpoint is required")
	}
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return nil, fmt.Errorf("client: generate id: %w", err)
	}
	return &Client{
		endpoints: endpoints,
		id:        hex.EncodeToString(b[:]),
		http: &http.Client{
			Timeout:       10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

// StatusError is a definite answer from the cluster other than success.
type StatusError struct {
	Code    int
	Message string
}

func (e *StatusError) Error() string { return fmt.Sprintf("raftkv: %d: %s", e.Code, e.Message) }

type response struct {
	code int
	body []byte
}

const maxAttempts = 30

func (c *Client) nextSeq() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	return c.seq
}

// do sends one logical request, following redirects and retrying until a definite answer or ctx ends.
func (c *Client) do(ctx context.Context, method, path string, query url.Values, body []byte, seq uint64) (response, error) {
	c.mu.Lock()
	target := c.leader
	c.mu.Unlock()
	if target == "" {
		target = c.endpoints[0]
	}
	next := 0
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		resp, redirect, err := c.once(ctx, target, method, path, query, body, seq)
		switch {
		case err == nil && redirect != "":
			target = redirect
			continue // a redirect is not a failure: no backoff
		case err == nil:
			c.mu.Lock()
			c.leader = target
			c.mu.Unlock()
			return resp, nil
		case ctx.Err() != nil:
			return response{}, ctx.Err()
		}
		lastErr = err
		next++
		target = c.endpoints[next%len(c.endpoints)]
		select {
		case <-ctx.Done():
			return response{}, ctx.Err()
		case <-time.After(min(time.Duration(attempt+1)*50*time.Millisecond, time.Second)):
		}
	}
	return response{}, fmt.Errorf("client: gave up after %d attempts: %w", maxAttempts, lastErr)
}

// once makes a single HTTP call. It returns a redirect target, or an error when the node could not give a
// definite answer (unreachable, 503, ...).
func (c *Client) once(ctx context.Context, target, method, path string, query url.Values, body []byte, seq uint64) (response, string, error) {
	u := url.URL{Scheme: "http", Host: target, Path: path, RawQuery: query.Encode()}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), bytes.NewReader(body))
	if err != nil {
		return response{}, "", fmt.Errorf("build request: %w", err)
	}
	if seq != 0 {
		req.Header.Set(api.HeaderClientID, c.id)
		req.Header.Set(api.HeaderSeq, strconv.FormatUint(seq, 10))
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return response{}, "", fmt.Errorf("%s %s: %w", method, target, err)
	}
	defer resp.Body.Close() //nolint:errcheck // body is fully read below
	data, err := io.ReadAll(io.LimitReader(resp.Body, api.MaxValueBytes+4096))
	if err != nil {
		return response{}, "", fmt.Errorf("read answer from %s: %w", target, err)
	}
	switch {
	case resp.StatusCode == http.StatusTemporaryRedirect:
		loc, err := url.Parse(resp.Header.Get("Location"))
		if err != nil || loc.Host == "" {
			return response{}, "", fmt.Errorf("bad redirect from %s", target)
		}
		return response{}, loc.Host, nil
	case resp.StatusCode == http.StatusServiceUnavailable:
		return response{}, "", fmt.Errorf("%s unavailable: %s", target, errorText(data))
	}
	return response{code: resp.StatusCode, body: data}, "", nil
}

func errorText(body []byte) string {
	var e api.ErrorResponse
	if json.Unmarshal(body, &e) == nil && e.Error != "" {
		return e.Error
	}
	return string(body)
}

func keyPath(key string) string { return "/kv/" + key }

func decode(r response, okCodes []int, v any) error {
	for _, c := range okCodes {
		if r.code == c {
			if err := json.Unmarshal(r.body, v); err != nil {
				return fmt.Errorf("client: decode answer: %w", err)
			}
			return nil
		}
	}
	return &StatusError{Code: r.code, Message: errorText(r.body)}
}

// Get reads key linearizably.
func (c *Client) Get(ctx context.Context, key string) (value string, found bool, err error) {
	r, err := c.do(ctx, http.MethodGet, keyPath(key), nil, nil, 0)
	if err != nil {
		return "", false, err
	}
	var g api.GetResponse
	if err := decode(r, []int{http.StatusOK, http.StatusNotFound}, &g); err != nil {
		return "", false, err
	}
	return g.Value, g.Found, nil
}

// Put sets key to value.
func (c *Client) Put(ctx context.Context, key, value string) error {
	r, err := c.do(ctx, http.MethodPut, keyPath(key), nil, []byte(value), c.nextSeq())
	if err != nil {
		return err
	}
	var p api.PutResponse
	return decode(r, []int{http.StatusOK}, &p)
}

// Delete removes key and reports whether it existed.
func (c *Client) Delete(ctx context.Context, key string) (existed bool, err error) {
	r, err := c.do(ctx, http.MethodDelete, keyPath(key), nil, nil, c.nextSeq())
	if err != nil {
		return false, err
	}
	var d api.DeleteResponse
	if err := decode(r, []int{http.StatusOK}, &d); err != nil {
		return false, err
	}
	return d.Existed, nil
}

// CAS sets key to value only if its current value equals expect; a nil expect requires the key to be absent.
// It returns whether the swap happened and the value the key holds afterwards.
func (c *Client) CAS(ctx context.Context, key string, expect *string, value string) (swapped bool, current string, err error) {
	q := url.Values{}
	if expect == nil {
		q.Set("absent", "true")
	} else {
		q.Set("expect", *expect)
	}
	r, err := c.do(ctx, http.MethodPut, keyPath(key), q, []byte(value), c.nextSeq())
	if err != nil {
		return false, "", err
	}
	var resp api.CASResponse
	if err := decode(r, []int{http.StatusOK, http.StatusConflict}, &resp); err != nil {
		return false, "", err
	}
	return resp.Swapped, resp.Value, nil
}

// AddServer adds a voter to the cluster. The new node must already be running, started with -join.
func (c *Client) AddServer(ctx context.Context, id uint64, addr string) error {
	return c.member(ctx, api.MemberRequest{Op: "add", ID: id, Addr: addr})
}

// RemoveServer removes a voter from the cluster.
func (c *Client) RemoveServer(ctx context.Context, id uint64) error {
	return c.member(ctx, api.MemberRequest{Op: "remove", ID: id})
}

func (c *Client) member(ctx context.Context, req api.MemberRequest) error {
	body, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("client: encode: %w", err)
	}
	r, err := c.do(ctx, http.MethodPost, "/members", nil, body, 0)
	if err != nil {
		return err
	}
	var p api.PutResponse
	return decode(r, []int{http.StatusOK}, &p)
}

// Status asks one specific node (not necessarily the leader) for its view.
func (c *Client) Status(ctx context.Context, addr string) (api.StatusResponse, error) {
	resp, redirect, err := c.once(ctx, addr, http.MethodGet, "/status", nil, nil, 0)
	if err != nil {
		return api.StatusResponse{}, err
	}
	if redirect != "" {
		return api.StatusResponse{}, errors.New("client: unexpected redirect")
	}
	var s api.StatusResponse
	return s, decode(resp, []int{http.StatusOK}, &s)
}
