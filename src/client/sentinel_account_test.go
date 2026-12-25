package client

import (
	"encoding/json"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/bbernhard/signal-cli-rest-api/utils"
	"github.com/stretchr/testify/assert"
)

// recvWithin fails the test instead of hanging when an expected step never
// happens, so a broken handshake reports where it stopped.
func recvWithin[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		var zero T
		return zero
	}
}

// waitForResponseRegistration blocks until getRaw is waiting for the reply to
// the request it just sent. getRaw writes the request before it installs the
// response channel, so a reply that arrives in that window is dropped by
// ReceiveData and the call then runs into its 30s timeout. The fake daemon in
// this test answers only after this point, which turns the photo-finish into a
// deterministic handshake.
func waitForResponseRegistration(t *testing.T, c *JsonRpc2Client) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		c.receivedResponsesMutex.Lock()
		pending := len(c.receivedResponsesById)
		c.receivedResponsesMutex.Unlock()
		if pending > 0 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("client never registered a response channel for the sent request")
}

// Test_SubscribeReceive_SentinelOmitsAccountParam verifies the
// MULTI_ACCOUNT_NUMBER sentinel is NOT serialized as params.account —
// the daemon dispatches the multi-command variant (subscribe all
// managers + future ones) only without the account param; with the
// sentinel it fails NotRegistered (cluster incident 2026-10-09).
func Test_SubscribeReceive_SentinelOmitsAccountParam(t *testing.T) {
	// Given: a fake json-rpc daemon that records the raw request line.
	// Listen returns an already-listening socket, so the dial below can never
	// run ahead of the listener; the daemon's reply waits for a signal that
	// only fires once the client is ready to receive it.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	assert.NoError(t, err)
	defer func() { _ = ln.Close() }()

	reqCh := make(chan []byte, 1)
	replyCh := make(chan struct{})
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		buf := make([]byte, 4096)
		n, _ := conn.Read(buf)
		reqCh <- buf[:n]
		<-replyCh
		// reply with the same request id so getRaw's routing matches
		var req struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(buf[:n], &req) != nil || req.ID == "" {
			_, _ = conn.Write([]byte(`{"jsonrpc":"2.0","id":"","result":7}` + "\n"))
			return
		}
		resp := fmt.Sprintf(`{"jsonrpc":"2.0","id":%q,"result":7}`+"\n", req.ID)
		_, _ = conn.Write([]byte(resp))
	}()

	c := NewJsonRpc2Client(utils.NewSignalCliApiConfig(), utils.MULTI_ACCOUNT_NUMBER)
	assert.NoError(t, c.Dial(ln.Addr().String(), 1))
	go c.ReceiveData(utils.MULTI_ACCOUNT_NUMBER, "")

	// When: subscribing with the sentinel
	type subscribeResult struct {
		id  int64
		err error
	}
	done := make(chan subscribeResult, 1)
	go func() {
		id, err := c.subscribeReceive(utils.MULTI_ACCOUNT_NUMBER)
		done <- subscribeResult{id: id, err: err}
	}()

	// Then: the call succeeds and the wire request carries no account param
	raw := recvWithin(t, reqCh, "the subscribeReceive request on the wire")
	waitForResponseRegistration(t, c)
	close(replyCh)
	res := recvWithin(t, done, "the subscribeReceive result")

	assert.NoError(t, res.err)
	assert.Equal(t, int64(7), res.id)
	var req map[string]any
	assert.NoError(t, json.Unmarshal(raw, &req))
	params, ok := req["params"].(map[string]any)
	if ok {
		_, has := params["account"]
		assert.False(t, has, "sentinel must not leak as params.account: %s", raw)
	}
}
