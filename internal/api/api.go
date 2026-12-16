// Package api holds the HTTP wire types shared by the server and the client.
package api

import "github.com/sandeep2194/raftkv/internal/raft"

// Request headers that make a retried write apply exactly once.
const (
	HeaderClientID = "X-Raftkv-Client-Id"
	HeaderSeq      = "X-Raftkv-Seq"
	// HeaderLeader names the leader's node id on redirects.
	HeaderLeader = "X-Raftkv-Leader"
)

// Limits on what the server accepts.
const (
	MaxKeyBytes   = 1024
	MaxValueBytes = 1 << 20
)

// GetResponse answers GET /kv/{key}.
type GetResponse struct {
	Found bool   `json:"found"`
	Value string `json:"value,omitempty"`
}

// PutResponse answers PUT /kv/{key} and POST /members.
type PutResponse struct {
	OK bool `json:"ok"`
}

// CASResponse answers PUT /kv/{key}?expect=... or ?absent=true. Value is the key's value after the call.
type CASResponse struct {
	Swapped bool   `json:"swapped"`
	Found   bool   `json:"found"`
	Value   string `json:"value,omitempty"`
}

// DeleteResponse answers an HTTP DELETE of /kv/{key}.
type DeleteResponse struct {
	Existed bool `json:"existed"`
}

// MemberRequest is the body of POST /members.
type MemberRequest struct {
	Op   string `json:"op"` // "add" or "remove"
	ID   uint64 `json:"id"`
	Addr string `json:"addr,omitempty"` // required for add
}

// StatusResponse answers GET /status.
type StatusResponse struct {
	Raft       raft.Status `json:"raft"`
	Addr       string      `json:"addr"`
	LeaderAddr string      `json:"leader_addr,omitempty"`
	Role       string      `json:"role"`
}

// ErrorResponse is the body of every non-2xx answer.
type ErrorResponse struct {
	Error string `json:"error"`
	// Retry means the outcome is unknown or the cluster is between leaders: retry with the same sequence number.
	Retry bool `json:"retry,omitempty"`
}
