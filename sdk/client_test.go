package eventflow

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"
)

func TestVerify(t *testing.T) {
	id := "11223344-5566-4788-99aa-bbccddeeff00"
	body := []byte(`{"type":"cart.created"}`)
	now := time.Now().Unix()
	for _, timestamp := range []int64{now, now - 600, now + 600} {
		ts := strconv.FormatInt(timestamp, 10)
		h := http.Header{}
		h.Set("X-EventFlow-Delivery", id)
		h.Set("X-EventFlow-Timestamp", ts)
		mac := hmac.New(sha256.New, []byte("demo"))
		mac.Write([]byte(ts + "." + id + "."))
		mac.Write(body)
		h.Set("X-EventFlow-Signature", hex.EncodeToString(mac.Sum(nil)))
		if Verify("demo", h, body) != (timestamp == now) || Verify("demo", h, []byte("{}")) || Verify("wrong", h, body) {
			t.Fatal("incorrect signature or timestamp handling")
		}
	}
}

func TestPublish(t *testing.T) {
	e, err := NewEvent("cart", "cart.created", nil)
	if err != nil || len(e.ID) != 36 {
		t.Fatal(e, err)
	}
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var events []Event
		if r.Method != "POST" || r.URL.Path != "/events" || r.Header.Get("X-API-Key") != "test" || json.NewDecoder(r.Body).Decode(&events) != nil || len(events) != 1 || events[0].ID != e.ID {
			t.Error("invalid publish")
		}
		w.WriteHeader(202)
		w.Write([]byte(`{"accepted":1}`))
	}))
	defer s.Close()
	c := Client{s.URL, "test"}
	if err := c.Publish(context.Background(), e); err != nil {
		t.Fatal(err)
	}
}
