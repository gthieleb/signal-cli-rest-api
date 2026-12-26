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

// Test_ReceiveData_DropsReplyAfterCallerTimeout pins that a reply which
// outlives its waiter never stalls the receive loop. The caller times out and
// returns; ReceiveData still holds the looked-up channel and must not block on
// a send nobody will read, otherwise every later JSON-RPC call on that
// connection times out too. The registered-but-unread entry is exactly the
// state ReceiveData is in between its lookup and its send, which a black-box
// test cannot reach without winning that race, so the test recreates it.
func Test_ReceiveData_DropsReplyAfterCallerTimeout(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	assert.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	connCh := make(chan net.Conn, 1)
	requestIDs := make(chan string, 8)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		connCh <- conn
		reader := bufio.NewReader(conn)
		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				return
			}
			var req struct {
				ID string `json:"id"`
			}
			if json.Unmarshal([]byte(line), &req) == nil && req.ID != "" {
				requestIDs <- req.ID
			}
		}
	}()

	c := NewJsonRpc2Client(utils.NewSignalCliApiConfig(), utils.MULTI_ACCOUNT_NUMBER)
	c.responseTimeout = 150 * time.Millisecond // test seam: the real default is 30s
	assert.NoError(t, c.Dial(ln.Addr().String(), 1))
	go c.ReceiveData(utils.MULTI_ACCOUNT_NUMBER, "")

	var wire net.Conn
	select {
	case wire = <-connCh:
	case <-time.After(5 * time.Second):
		t.Fatal("fake daemon never accepted the connection")
	}

	// First call: the daemon stays silent, the caller gives up.
	_, err = c.subscribeReceive(utils.MULTI_ACCOUNT_NUMBER)
	assert.Error(t, err, "the first call must time out")
	// The 150ms seam only exists to make the first call give up quickly. The
	// second call gets a realistic budget: with the stale reply unread, a
	// loaded runner must not turn a slow reply into a flake.
	c.responseTimeout = 5 * time.Second
	var lateID string
	select {
	case lateID = <-requestIDs:
	case <-time.After(5 * time.Second):
		t.Fatal("no request reached the fake daemon")
	}

	// Recreate the window: the entry for the timed-out id is still visible to
	// ReceiveData, but no caller reads the channel any more.
	orphan := make(chan JsonRpc2MessageResponse)
	c.receivedResponsesMutex.Lock()
	c.receivedResponsesById[lateID] = orphan
	c.receivedResponsesMutex.Unlock()

	// The daemon answers only now, long after the caller timed out.
	lateReply := fmt.Sprintf(`{"jsonrpc":"2.0","id":%q,"result":1}`+"\n", lateID)
	_, err = wire.Write([]byte(lateReply))
	assert.NoError(t, err)

	// A second, normal request on the same connection must still get through.
	done := make(chan error, 1)
	go func() {
		_, err := c.subscribeReceive(utils.MULTI_ACCOUNT_NUMBER)
		done <- err
	}()
	var nextID string
	select {
	case nextID = <-requestIDs:
	case <-time.After(5 * time.Second):
		t.Fatal("second request never reached the fake daemon")
	}
	reply := fmt.Sprintf(`{"jsonrpc":"2.0","id":%q,"result":7}`+"\n", nextID)
	_, err = wire.Write([]byte(reply))
	assert.NoError(t, err)

	select {
	case err := <-done:
		assert.NoError(t, err, "second request failed — the loop is stuck on the stale reply")
	case <-time.After(10 * time.Second):
		t.Fatal("second request never completed — the receive loop is stuck on the stale reply")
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
