package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/bbernhard/signal-cli-rest-api/storage"
)

func newMessageTestServer(t *testing.T) (*gin.Engine, *storage.Storage) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	st, err := storage.New(filepath.Join(t.TempDir(), "data"))
	if err != nil {
		t.Fatalf("storage.New: %s", err)
	}
	t.Cleanup(func() { st.Close() })
	a := &Api{storage: st}
	r := gin.New()
	r.GET("/v1/messages/:number", a.GetMessages)
	return r, st
}

func storeTestMessage(t *testing.T, st *storage.Storage, account string, ts int64, body string) {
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
	if err := st.StoreMessage(account, env); err != nil {
		t.Fatalf("StoreMessage(%d): %s", ts, err)
	}
}

type messagesResponse struct {
	Messages []storage.Message `json:"messages"`
	Total    int               `json:"total"`
}

func getMessages(t *testing.T, r *gin.Engine, query string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/v1/messages/+49123456789"+query, nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func Test_GetMessages_OrderAscQuery(t *testing.T) {
	r, st := newMessageTestServer(t)
	storeTestMessage(t, st, "+49123456789", 3000, "third")
	storeTestMessage(t, st, "+49123456789", 1000, "first")
	storeTestMessage(t, st, "+49123456789", 2000, "second")

	w := getMessages(t, r, "?order=asc")
	if w.Code != 200 {
		t.Fatalf("status = %d, body %s", w.Code, w.Body.String())
	}
	var resp messagesResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %s", err)
	}
	if len(resp.Messages) != 3 {
		t.Fatalf("len = %d, wanted 3", len(resp.Messages))
	}
	if resp.Messages[0].Timestamp != 1000 || resp.Messages[2].Timestamp != 3000 {
		t.Fatalf("ascending order not applied: %d..%d", resp.Messages[0].Timestamp, resp.Messages[2].Timestamp)
	}
}

func Test_GetMessages_InvalidOrderRejected(t *testing.T) {
	r, st := newMessageTestServer(t)
	storeTestMessage(t, st, "+49123456789", 1000, "first")

	w := getMessages(t, r, "?order=sideways")
	if w.Code != 400 {
		t.Fatalf("status = %d, wanted 400 for invalid order", w.Code)
	}
}

func Test_GetMessages_SinceIDQuery(t *testing.T) {
	r, st := newMessageTestServer(t)
	storeTestMessage(t, st, "+49123456789", 1000, "first")
	storeTestMessage(t, st, "+49123456789", 2000, "second")
	storeTestMessage(t, st, "+49123456789", 3000, "third")

	all := getMessages(t, r, "?order=asc")
	var resp messagesResponse
	if err := json.Unmarshal(all.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %s", err)
	}
	if len(resp.Messages) != 3 {
		t.Fatalf("len = %d, wanted 3", len(resp.Messages))
	}
	second := resp.Messages[1].ID

	w := getMessages(t, r, "?order=asc&since_id="+strconv.FormatInt(second, 10))
	if w.Code != 200 {
		t.Fatalf("status = %d, body %s", w.Code, w.Body.String())
	}
	var after messagesResponse
	if err := json.Unmarshal(w.Body.Bytes(), &after); err != nil {
		t.Fatalf("decode: %s", err)
	}
	if len(after.Messages) != 1 || after.Messages[0].Timestamp != 3000 {
		t.Fatalf("since_id not exclusive: %+v", after.Messages)
	}
}

func Test_GetMessages_EmptyResultIsArray(t *testing.T) {
	r, _ := newMessageTestServer(t)

	w := getMessages(t, r, "?order=asc")
	if w.Code != 200 {
		t.Fatalf("status = %d, body %s", w.Code, w.Body.String())
	}
	var body map[string]json.RawMessage
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode: %s", err)
	}
	if got := string(body["messages"]); got != "[]" {
		t.Fatalf("messages = %s, wanted [] (empty array, not null)", got)
	}
}

func Test_GetMessages_InvalidSinceIDRejected(t *testing.T) {
	r, st := newMessageTestServer(t)
	storeTestMessage(t, st, "+49123456789", 1000, "first")

	w := getMessages(t, r, "?since_id=abc")
	if w.Code != 400 {
		t.Fatalf("status = %d, wanted 400 for invalid since_id", w.Code)
	}
}
