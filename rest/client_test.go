package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestClientQuery(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/rest/sql" || r.Method != http.MethodPost {
			t.Errorf("request %s %s", r.Method, r.URL.Path)
		}
		u, p, ok := r.BasicAuth()
		if !ok || u != "root" || p != "taosdata" {
			t.Errorf("bad auth")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"code":0,"desc":"","column_meta":[["ts","TIMESTAMP",8]],"data":[[1]],"rows":1}`))
	}))
	defer s.Close()
	r, err := (&Client{BaseURL: s.URL, User: "root", Password: "taosdata"}).Query(context.Background(), "select 1")
	if err != nil || r.Rows != 1 || len(r.Data) != 1 {
		t.Fatalf("response=%+v err=%v", r, err)
	}
}

func TestClientQueryErrors(t *testing.T) {
	for _, tc := range []struct {
		name, sql, body string
		status          int
	}{
		{"empty", " ", "", 0},
		{"server", "select 1", `{"code":123,"desc":"bad"}`, 200},
		{"http", "select 1", `oops`, 500},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.status == 0 {
				if _, err := (&Client{}).Query(context.Background(), tc.sql); err == nil {
					t.Fatal("empty SQL accepted")
				}
				return
			}
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer s.Close()
			if _, err := (&Client{BaseURL: s.URL}).Query(context.Background(), tc.sql); err == nil {
				t.Fatal("error response accepted")
			}
		})
	}
}

func TestClientExec(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"rows":3}`))
	}))
	defer s.Close()
	n, err := (&Client{BaseURL: s.URL}).Exec(context.Background(), "insert into t values (now,1)")
	if err != nil || n != 3 {
		t.Fatalf("affected=%d err=%v", n, err)
	}
}

func TestClientRejectsOversizedSQL(t *testing.T) {
	if _, err := (&Client{}).Query(context.Background(), string(make([]byte, maxSQLBytes+1))); err == nil {
		t.Fatal("oversized SQL accepted")
	}
}
