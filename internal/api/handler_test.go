package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/ssenthilnathan3/kvgo/internal/persistence"
	"github.com/ssenthilnathan3/kvgo/internal/store"
)

func setupRouter(s *store.Store) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()

	h := Handler{
		Store:     s,
		Replicate: func(key, value string) {},
	}

	r.POST("/keys", h.CreateKey)
	r.GET("/keys/:key", h.GetKey)
	r.DELETE("/keys/:key", h.DeleteKey)

	return r
}

func TestCreateKey(t *testing.T) {
	s := &store.Store{
		Data:      make(map[string]persistence.Entry),
		Persister: &nopPersister{},
		WAL:       &nopWAL{},
	}
	r := setupRouter(s)

	body, _ := json.Marshal(map[string]string{"hello": "world"})
	req := httptest.NewRequest(http.MethodPost, "/keys", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}

	val, err := s.Get("hello")
	if err != nil {
		t.Fatalf("expected key to exist: %v", err)
	}
	if val != "world" {
		t.Fatalf("expected world, got %s", val)
	}
}

func TestCreateKeyInvalidJSON(t *testing.T) {
	s := &store.Store{
		Data:      make(map[string]persistence.Entry),
		Persister: &nopPersister{},
		WAL:       &nopWAL{},
	}
	r := setupRouter(s)

	req := httptest.NewRequest(http.MethodPost, "/keys", bytes.NewReader([]byte("not json")))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", w.Code)
	}
}

func TestGetKey(t *testing.T) {
	s := &store.Store{
		Data: map[string]persistence.Entry{
			"hello": {Value: "world"},
		},
		Persister: &nopPersister{},
		WAL:       &nopWAL{},
	}
	r := setupRouter(s)

	req := httptest.NewRequest(http.MethodGet, "/keys/hello", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
}

func TestGetKeyMissing(t *testing.T) {
	s := &store.Store{
		Data:      make(map[string]persistence.Entry),
		Persister: &nopPersister{},
		WAL:       &nopWAL{},
	}
	r := setupRouter(s)

	req := httptest.NewRequest(http.MethodGet, "/keys/missing", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", w.Code)
	}
}

func TestDeleteKey(t *testing.T) {
	s := &store.Store{
		Data: map[string]persistence.Entry{
			"hello": {Value: "world"},
		},
		Persister: &nopPersister{},
		WAL:       &nopWAL{},
	}
	r := setupRouter(s)

	req := httptest.NewRequest(http.MethodDelete, "/keys/hello", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}

	_, err := s.Get("hello")
	if err == nil {
		t.Fatal("expected key to be deleted")
	}
}

func TestDeleteKeyMissing(t *testing.T) {
	s := &store.Store{
		Data:      make(map[string]persistence.Entry),
		Persister: &nopPersister{},
		WAL:       &nopWAL{},
	}
	r := setupRouter(s)

	req := httptest.NewRequest(http.MethodDelete, "/keys/missing", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", w.Code)
	}
}

type nopPersister struct{}

func (n *nopPersister) Load() (persistence.Snapshot, error) {
	return persistence.Snapshot{Data: make(map[string]persistence.Entry)}, nil
}
func (n *nopPersister) Save(persistence.Snapshot) error { return nil }

type nopWAL struct{}

func (n *nopWAL) AppendLog(currentTerm, index int64, timestamp, command, key, value string) error {
	return nil
}
func (n *nopWAL) LoadWAL() ([]persistence.WAL, error) { return nil, nil }
func (n *nopWAL) TruncateLog() error                  { return nil }
