package main

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/jackc/pgx/v5/pgxpool"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

func call(h http.Handler, method, path, key, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("X-API-Key", "test")
	r.Header.Set("Idempotency-Key", key)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}
func TestValidation(t *testing.T) {
	h := handler(store{}, "test")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/products/flash", nil))
	if w.Code != 401 {
		t.Fatal(w.Code)
	}
	for _, b := range []string{`{}`, `{"sku":"x","quantity":-1}`, `{"sku":"x","quantity":1}{}`, `{"sku":"x","quantity":1,"price":1}`} {
		if call(h, "POST", "/orders", "k", b).Code != 400 {
			t.Error(b)
		}
	}
	if call(h, "POST", "/orders", "", `{"sku":"x","quantity":1}`).Code != 400 {
		t.Error("accepted missing key")
	}
}

func TestFlashSale(t *testing.T) { flashSale(t) }

func BenchmarkFlashSale(b *testing.B) {
	for i := 0; i < b.N; i++ {
		flashSale(b)
	}
}

func flashSale(t testing.TB) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set TEST_DATABASE_URL to a disposable PostgreSQL database")
	}
	ctx := context.Background()
	db, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sql, err := os.ReadFile("../../migrations/001.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(ctx, string(sql)); err != nil {
		t.Fatal(err)
	}
	sku := fmt.Sprint(time.Now().UnixNano())
	if _, err = db.Exec(ctx, "INSERT INTO inventory.products VALUES($1,10)", sku); err != nil {
		t.Fatal(err)
	}
	defer db.Exec(ctx, "DELETE FROM inventory.products WHERE sku=$1", sku)
	defer db.Exec(ctx, "DELETE FROM sales.orders WHERE sku=$1", sku)
	h := handler(store{db}, "test")
	body := fmt.Sprintf(`{"sku":"%s","quantity":1}`, sku)
	parallel := func(n int, f func(int)) {
		var wg sync.WaitGroup
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func() { defer wg.Done(); f(i) }()
		}
		wg.Wait()
	}
	var mu sync.Mutex
	ids := map[string]string{}
	buy := func(key string, duplicate bool) {
		w := call(h, "POST", "/orders", key, body)
		if w.Code == 409 && !duplicate {
			return
		}
		var o Order
		if (w.Code != 201 && w.Code != 200) || json.Unmarshal(w.Body.Bytes(), &o) != nil || o.ID == "" || o.Status != "confirmed" {
			t.Error(w.Code, w.Body.String())
			return
		}
		mu.Lock()
		defer mu.Unlock()
		if prior := ids[key]; prior != "" && prior != o.ID {
			t.Error("duplicate order")
		}
		ids[key] = o.ID
	}
	parallel(20, func(i int) { buy(sku, true) })
	if call(h, "POST", "/orders", sku, strings.Replace(body, ":1}", ":2}", 1)).Code != 409 {
		t.Fatal("key conflict")
	}
	parallel(80, func(i int) { buy(fmt.Sprintf("%s-%d", sku, i), false) })
	stock := func(want int) {
		w := call(h, "GET", "/products/"+sku, "", "")
		var p struct{ Stock int }
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &p) != nil || p.Stock != want {
			t.Fatal(w.Body.String())
		}
	}
	if len(ids) != 10 {
		t.Fatal(len(ids))
	}
	stock(0)
	for _, id := range ids {
		path := "/orders/" + id
		parallel(4, func(i int) {
			if call(h, "POST", path+"/cancel", "", "").Code != 200 {
				t.Error("cancel failed")
			}
		})
		if !strings.Contains(call(h, "GET", path, "", "").Body.String(), "cancelled") {
			t.Error("wrong status")
		}
	}
	stock(10)
	var n int
	if err := db.QueryRow(ctx, "SELECT count(*) FROM sales.orders WHERE sku=$1", sku).Scan(&n); err != nil || n != 10 {
		t.Fatal(n, err)
	}
}
