package client

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/bbernhard/signal-cli-rest-api/utils"
	"github.com/stretchr/testify/assert"
)

// startImmediateReplyDaemon starts a fake json-rpc daemon that answers every
// request line immediately (same id back, result 7) and returns its address.
// No delay on purpose: the reply is the adversarial case for a client that
// registers its response channel only after the request went out.
func startImmediateReplyDaemon(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	assert.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = conn.Close() }()
				reader := bufio.NewReader(conn)
				for {
					line, err := reader.ReadString('\n')
					if err != nil {
						return
					}
					var req struct {
						ID string `json:"id"`
					}
					if json.Unmarshal([]byte(line), &req) != nil || req.ID == "" {
						return
					}
					resp := fmt.Sprintf(`{"jsonrpc":"2.0","id":%q,"result":7}`+"\n", req.ID)
					if _, err := conn.Write([]byte(resp)); err != nil {
						return
					}
				}
			}()
		}
	}()

	return ln.Addr().String()
}

// newConnectedClient dials the given daemon and starts its receive loop.
func newConnectedClient(t *testing.T, address string) *JsonRpc2Client {
	t.Helper()
	c := NewJsonRpc2Client(utils.NewSignalCliApiConfig(), utils.MULTI_ACCOUNT_NUMBER)
	assert.NoError(t, c.Dial(address, 1))
	go c.ReceiveData(utils.MULTI_ACCOUNT_NUMBER, "")
	return c
}

// Test_GetRaw_ImmediateReplyIsNotDropped pins the ordering inside getRaw: the
// response channel for a request id must exist before the request leaves the
// socket. An immediate reply used to win the race against the registration,
// ReceiveData found no waiter for the id, dropped the reply, and the call then
// waited out its 30s timeout.
func Test_GetRaw_ImmediateReplyIsNotDropped(t *testing.T) {
	c := newConnectedClient(t, startImmediateReplyDaemon(t))

	const rounds = 200
	for i := 0; i < rounds; i++ {
		done := make(chan error, 1)
		go func() {
			_, err := c.subscribeReceive(utils.MULTI_ACCOUNT_NUMBER)
			done <- err
		}()
		select {
		case err := <-done:
			if !assert.NoError(t, err, "round %d lost the immediate reply", i) {
				return
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("round %d: reply never routed back — it was dropped before the waiter existed", i)
		}
	}
}

// Test_GetRaw_ConcurrentRepliesAreRouted keeps several requests in flight at
// once: ReceiveData looks up and removes entries in receivedResponsesById while
// getRaw registers and deletes them. Run with -race, this fails when the lookup
// is not guarded by receivedResponsesMutex.
func Test_GetRaw_ConcurrentRepliesAreRouted(t *testing.T) {
	c := newConnectedClient(t, startImmediateReplyDaemon(t))

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				if _, err := c.subscribeReceive(utils.MULTI_ACCOUNT_NUMBER); err != nil {
					t.Errorf("subscribeReceive: %s — a concurrent reply was lost", err)
					return
				}
			}
		}()
	}
	wg.Wait()
}
