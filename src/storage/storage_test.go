package storage

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
)

func newTestStorage(t *testing.T) *Storage {
	t.Helper()
	dir := t.TempDir()
	s, err := New(filepath.Join(dir, "data"))
	if err != nil {
		t.Fatalf("storage.New: %s", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// auto-mode notification shape (signal-cli-jsonrpc(5)): the daemon pushes
// {"account":…,"envelope":{…}} on the json-rpc connection; persistReceivedMessage
// feeds the inner envelope map into StoreMessage.
var dataMessageEnvelope = map[string]interface{}{
	"account": "+49123456789",
	"envelope": map[string]interface{}{
		"source":       "+491112222",
		"sourceNumber": "+491112222",
		"sourceUuid":   "11111111-2222-3333-4444-555555555555",
		"sourceName":   "Erika",
		"sourceDevice": float64(2),
		"timestamp":    float64(1631458508784),
		"dataMessage": map[string]interface{}{
			"timestamp":        float64(1631458508784),
			"message":          "foobar",
			"expiresInSeconds": float64(0),
			"attachments":      []interface{}{},
		},
	},
}

func Test_StoreMessage_Roundtrip_NestedDataMessage(t *testing.T) {
	s := newTestStorage(t)

	if err := s.StoreMessage("+49123456789", dataMessageEnvelope); err != nil {
		t.Fatalf("StoreMessage: %s", err)
	}

	messages, total, err := s.GetMessages("+49123456789", 100, 0, map[string]interface{}{})
	if err != nil {
		t.Fatalf("GetMessages: %s", err)
	}
	if total != 1 || len(messages) != 1 {
		t.Fatalf("total=%d len=%d, wanted 1/1", total, len(messages))
	}

	msg := messages[0]
	if msg.Sender != "+491112222" {
		t.Errorf("sender = %q, wanted envelope sourceNumber", msg.Sender)
	}
	if msg.Body != "foobar" {
		t.Errorf("body = %q, wanted dataMessage.message", msg.Body)
	}
	if msg.MessageType != "text" {
		t.Errorf("message type = %q, wanted text", msg.MessageType)
	}
	if msg.Timestamp != 1631458508784 {
		t.Errorf("timestamp = %d, wanted envelope timestamp (millis)", msg.Timestamp)
	}
	if msg.Account != "+49123456789" {
		t.Errorf("account = %q, wanted the account passed by the caller", msg.Account)
	}
	var storedEnvelope map[string]interface{}
	if err := json.Unmarshal([]byte(msg.EnvelopeJSON), &storedEnvelope); err != nil {
		t.Fatalf("envelope_json not json: %s", err)
	}
	if _, ok := storedEnvelope["dataMessage"]; !ok {
		t.Errorf("envelope_json should hold the inner envelope, got %s", msg.EnvelopeJSON)
	}
}

func Test_StoreMessage_Roundtrip_ManualWrapper(t *testing.T) {
	// The receive loop (client package) unwraps
	// {"subscription":N,"result":{…}} and extracts the account via the
	// notification's "account" field before calling StoreMessage. Mirror
	// that sequence here without importing the client package.
	wrapper := struct {
		Subscription int64           `json:"subscription"`
		Result       json.RawMessage `json:"result"`
	}{}
	if err := json.Unmarshal(json.RawMessage(`{"subscription":0,"result":{"account":"+49123456789","envelope":{"sourceNumber":"+491112222","timestamp":1631458508785,"dataMessage":{"message":"manual"}}}}`), &wrapper); err != nil {
		t.Fatalf("unmarshal wrapper: %s", err)
	}

	probe := struct {
		Account  string          `json:"account"`
		Envelope json.RawMessage `json:"envelope"`
	}{}
	if err := json.Unmarshal(wrapper.Result, &probe); err != nil {
		t.Fatalf("unmarshal result: %s", err)
	}
	if probe.Account != "+49123456789" {
		t.Fatalf("account extraction mismatch: %q", probe.Account)
	}
	var parsed map[string]interface{}
	if err := json.Unmarshal(probe.Envelope, &parsed); err != nil {
		t.Fatalf("unmarshal envelope: %s", err)
	}

	s := newTestStorage(t)
	if err := s.StoreMessage(probe.Account, parsed); err != nil {
		t.Fatalf("StoreMessage: %s", err)
	}

	messages, _, err := s.GetMessages("+49123456789", 100, 0, map[string]interface{}{})
	if err != nil {
		t.Fatalf("GetMessages: %s", err)
	}
	if len(messages) != 1 || messages[0].Body != "manual" {
		t.Fatalf("manual-mode roundtrip failed: %+v", messages)
	}
}

func Test_StoreMessage_ReceiptOnlyEnvelopeIsSkipped(t *testing.T) {
	s := newTestStorage(t)

	envelope := map[string]interface{}{
		"account": "+49123456789",
		"envelope": map[string]interface{}{
			"source":         "+491112222",
			"sourceDevice":   float64(1),
			"timestamp":      float64(1631458508786),
			"receiptMessage": map[string]interface{}{"type": "DELIVERY"},
		},
	}
	if err := s.StoreMessage("+49123456789", envelope); err != nil {
		t.Fatalf("receipt-only envelope must be a silent no-op, got error: %s", err)
	}

	_, total, err := s.GetMessages("+49123456789", 100, 0, map[string]interface{}{})
	if err != nil {
		t.Fatalf("GetMessages: %s", err)
	}
	if total != 0 {
		t.Errorf("total = %d, wanted 0 (no storable content)", total)
	}

	if !errors.Is(ErrNotStored, ErrNotStored) {
		t.Error("ErrNotStored sentinel missing")
	}
}

func Test_StoreMessage_LegacyFlatEnvelope(t *testing.T) {
	s := newTestStorage(t)

	envelope := map[string]interface{}{
		"source":       "+491112222",
		"timestamp":    float64(1631458508787),
		"message":      "legacy body",
		"sourceDevice": float64(1),
	}
	if err := s.StoreMessage("+49123456789", envelope); err != nil {
		t.Fatalf("StoreMessage: %s", err)
	}

	messages, total, err := s.GetMessages("+49123456789", 100, 0, map[string]interface{}{})
	if err != nil {
		t.Fatalf("GetMessages: %s", err)
	}
	if total != 1 {
		t.Fatalf("total = %d, wanted 1", total)
	}
	if messages[0].Body != "legacy body" {
		t.Errorf("body = %q, wanted legacy fallback", messages[0].Body)
	}
}

func Test_StoreMessage_GroupMessageKeepsGroupId(t *testing.T) {
	s := newTestStorage(t)

	envelope := map[string]interface{}{
		"account": "+49123456789",
		"envelope": map[string]interface{}{
			"source":    "+491112222",
			"timestamp": float64(1631458508788),
			"dataMessage": map[string]interface{}{
				"message": "group hello",
				"groupInfo": map[string]interface{}{
					"groupId": "BASE64GROUPID==",
				},
			},
		},
	}
	if err := s.StoreMessage("+49123456789", envelope); err != nil {
		t.Fatalf("StoreMessage: %s", err)
	}

	messages, _, err := s.GetMessages("+49123456789", 100, 0, map[string]interface{}{})
	if err != nil {
		t.Fatalf("GetMessages: %s", err)
	}
	if len(messages) != 1 || messages[0].GroupID != "BASE64GROUPID==" {
		t.Fatalf("group id not persisted: %+v", messages)
	}
}

// mustStore persists one text message at the given timestamp and returns its
// row id. Cursor tests need the id, which StoreMessage does not return.
func mustStore(t *testing.T, s *Storage, account string, ts int64, body string) int64 {
	t.Helper()
	env := map[string]interface{}{
		"account": account,
		"envelope": map[string]interface{}{
			"source":    "+491112222",
			"timestamp": float64(ts),
			"dataMessage": map[string]interface{}{
				"message": body,
			},
		},
	}
	if err := s.StoreMessage(account, env); err != nil {
		t.Fatalf("StoreMessage(%d): %s", ts, err)
	}
	msgs, _, err := s.GetMessages(account, 1000, 0, map[string]interface{}{"since": ts, "until": ts})
	if err != nil {
		t.Fatalf("GetMessages after store: %s", err)
	}
	if len(msgs) == 0 {
		t.Fatalf("stored message at %d not found", ts)
	}
	return msgs[0].ID
}

func Test_GetMessages_DefaultOrderStaysDescending(t *testing.T) {
	s := newTestStorage(t)
	const acct = "+49123456789"
	mustStore(t, s, acct, 1000, "first")
	mustStore(t, s, acct, 3000, "third")
	mustStore(t, s, acct, 2000, "second")

	msgs, _, err := s.GetMessages(acct, 100, 0, map[string]interface{}{})
	if err != nil {
		t.Fatalf("GetMessages: %s", err)
	}
	if len(msgs) != 3 {
		t.Fatalf("len = %d, wanted 3", len(msgs))
	}
	if msgs[0].Timestamp != 3000 || msgs[2].Timestamp != 1000 {
		t.Fatalf("default order changed: %d..%d, wanted 3000..1000", msgs[0].Timestamp, msgs[2].Timestamp)
	}
}

func Test_GetMessages_AscendingOrder(t *testing.T) {
	s := newTestStorage(t)
	const acct = "+49123456789"
	mustStore(t, s, acct, 3000, "third")
	mustStore(t, s, acct, 1000, "first")
	mustStore(t, s, acct, 2000, "second")

	msgs, _, err := s.GetMessages(acct, 100, 0, map[string]interface{}{"order": "asc"})
	if err != nil {
		t.Fatalf("GetMessages: %s", err)
	}
	if len(msgs) != 3 {
		t.Fatalf("len = %d, wanted 3", len(msgs))
	}
	for i, want := range []int64{1000, 2000, 3000} {
		if msgs[i].Timestamp != want {
			t.Fatalf("position %d = %d, wanted %d (ascending)", i, msgs[i].Timestamp, want)
		}
	}
}

func Test_GetMessages_SinceIDIsExclusive(t *testing.T) {
	s := newTestStorage(t)
	const acct = "+49123456789"
	first := mustStore(t, s, acct, 1000, "first")
	second := mustStore(t, s, acct, 2000, "second")
	third := mustStore(t, s, acct, 3000, "third")
	if !(first < second && second < third) {
		t.Fatalf("ids not ascending: %d %d %d", first, second, third)
	}

	msgs, _, err := s.GetMessages(acct, 100, 0, map[string]interface{}{"since_id": second, "order": "asc"})
	if err != nil {
		t.Fatalf("GetMessages: %s", err)
	}
	if len(msgs) != 1 || msgs[0].ID != third {
		t.Fatalf("since_id cursor returned %+v, wanted only id %d", msgs, third)
	}
}

func Test_GetMessages_BurstSameTimestampWithoutLoss(t *testing.T) {
	s := newTestStorage(t)
	const acct = "+49123456789"
	const burst = 120
	// Identical timestamp for every row is the adversarial case: ordering by
	// timestamp alone cannot advance a cursor past the limit.
	for i := 0; i < burst; i++ {
		mustStore(t, s, acct, 1700000000000, "burst")
	}

	seen := make(map[int64]bool, burst)
	var cursor int64
	for round := 0; round < 10; round++ {
		msgs, _, err := s.GetMessages(acct, 50, 0, map[string]interface{}{"since_id": cursor, "order": "asc"})
		if err != nil {
			t.Fatalf("round %d: %s", round, err)
		}
		if len(msgs) == 0 {
			break
		}
		for _, m := range msgs {
			if seen[m.ID] {
				t.Fatalf("duplicate id %d in round %d", m.ID, round)
			}
			seen[m.ID] = true
		}
		next := msgs[len(msgs)-1].ID
		if next <= cursor {
			t.Fatalf("cursor did not advance: %d -> %d", cursor, next)
		}
		cursor = next
	}
	if len(seen) != burst {
		t.Fatalf("processed %d of %d messages — cursor lost rows", len(seen), burst)
	}
}

// A since_id walk must be ordered by the cursor column. When one row carries an
// older timestamp than rows stored before it, timestamp ordering re-serves
// already seen rows and drops others: the walk is paged by id, so only id order
// guarantees "every row exactly once".
func Test_GetMessages_SinceIDWalkCoversOutOfOrderTimestamps(t *testing.T) {
	s := newTestStorage(t)
	const acct = "+49123456789"
	mustStore(t, s, acct, 1000, "first")
	mustStore(t, s, acct, 3000, "third")
	mustStore(t, s, acct, 2000, "second")
	mustStore(t, s, acct, 500, "delayed, older timestamp")
	const rows = 4
	const pageSize = 2

	seen := make(map[int64]bool, rows)
	var cursor int64
	for round := 0; round < 10; round++ {
		msgs, _, err := s.GetMessages(acct, pageSize, 0, map[string]interface{}{"since_id": cursor, "order": "asc"})
		if err != nil {
			t.Fatalf("round %d: %s", round, err)
		}
		if len(msgs) == 0 {
			break
		}
		for _, m := range msgs {
			if seen[m.ID] {
				t.Fatalf("round %d returned id %d twice — cursor walk re-reads rows", round, m.ID)
			}
			seen[m.ID] = true
		}
		cursor = msgs[len(msgs)-1].ID
	}
	if len(seen) != rows {
		t.Fatalf("walk saw %d of %d rows — cursor lost rows", len(seen), rows)
	}
}

func Test_StoreMessage_GetMessagesFilterIsolation(t *testing.T) {
	s := newTestStorage(t)

	if err := s.StoreMessage("+49123456789", dataMessageEnvelope); err != nil {
		t.Fatalf("StoreMessage: %s", err)
	}

	// The gateway polls by registered number — rows for other accounts
	// (or a mis-keyed sentinel account) must not leak into the result.
	_, total, err := s.GetMessages("<multi-account>", 100, 0, map[string]interface{}{})
	if err != nil {
		t.Fatalf("GetMessages: %s", err)
	}
	if total != 0 {
		t.Errorf("other-account query returned %d rows, wanted 0", total)
	}
}
