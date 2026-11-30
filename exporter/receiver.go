package exporter

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"syscall"

	"spanfoundry/intake"
)

const deliverySuffix = ".json"

type Receiver struct {
	mu     sync.RWMutex
	dir    string
	lock   *os.File
	closed bool
}

type Received struct {
	Page Page           `json:"page"`
	Ack  Acknowledgment `json:"ack"`
	// Status may be set to StatusAbsent on a readback whose page the receiver
	// has explicitly not applied (for example, one it was never handed).
	Status Status `json:"status,omitempty"`
}

// StatusAbsent is the explicit readback marker for an unapplied page. The
// sender treats only this marker, and not a missing or malformed body, as
// permission to resend an in-flight page.
type Status string

const StatusAbsent Status = "absent"

func OpenReceiver(dir string) (*Receiver, error) {
	if dir == "" {
		return nil, errors.New("receiver directory required")
	}
	if err := os.MkdirAll(dir, 0750); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(dir, ".receiver.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lock.Close()
		return nil, fmt.Errorf("receiver directory already in use: %w", err)
	}
	return &Receiver{dir: dir, lock: lock}, nil
}

func (r *Receiver) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	return r.lock.Close()
}

func (r *Receiver) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/pages", r.receiveHTTP)
	mux.HandleFunc("GET /v1/pages", r.listHTTP)
	mux.HandleFunc("GET /v1/pages/{id}", r.readHTTP)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, req *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	return mux
}

func (r *Receiver) receiveHTTP(w http.ResponseWriter, req *http.Request) {
	if err := intake.JSONContent(req); err != nil {
		writeResponse(w, http.StatusUnsupportedMediaType, map[string]string{"error": err.Error()})
		return
	}
	var page Page
	if err := intake.DecodeJSON(http.MaxBytesReader(w, req.Body, MaxPayloadBytes), &page); err != nil {
		writeResponse(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if req.Header.Get("Idempotency-Key") != page.ID {
		writeResponse(w, http.StatusBadRequest, map[string]string{"error": "idempotency key does not match page"})
		return
	}
	if err := page.Validate(); err != nil {
		writeResponse(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	ack, exists, err := r.commit(page)
	if err != nil {
		writeResponse(w, http.StatusInternalServerError, map[string]string{"error": "persisting page failed"})
		return
	}
	status := http.StatusCreated
	if exists {
		status = http.StatusOK
	}
	writeResponse(w, status, ack)
}

func (r *Receiver) readHTTP(w http.ResponseWriter, req *http.Request) {
	id := req.PathValue("id")
	if !validPageID(id) {
		writeResponse(w, http.StatusBadRequest, map[string]string{"error": "invalid page identifier"})
		return
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		writeResponse(w, http.StatusServiceUnavailable, map[string]string{"error": "receiver closed"})
		return
	}
	page, err := r.read(id)
	switch {
	case errors.Is(err, os.ErrNotExist):
		writeResponse(w, http.StatusNotFound, map[string]string{"error": "page not found"})
	case err != nil:
		writeResponse(w, http.StatusInternalServerError, map[string]string{"error": "reading page failed"})
	default:
		writeResponse(w, http.StatusOK, page)
	}
}

func (r *Receiver) listHTTP(w http.ResponseWriter, req *http.Request) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		writeResponse(w, http.StatusServiceUnavailable, map[string]string{"error": "receiver closed"})
		return
	}
	entries, err := os.ReadDir(r.dir)
	if err != nil {
		writeResponse(w, http.StatusInternalServerError, map[string]string{"error": "listing pages failed"})
		return
	}
	ids := make([]string, 0)
	for _, entry := range entries {
		name := entry.Name()
		if entry.Type().IsRegular() && len(name) == sha256.Size*2+len(deliverySuffix) &&
			name[sha256.Size*2:] == deliverySuffix && validPageID(name[:sha256.Size*2]) {
			ids = append(ids, name[:sha256.Size*2])
		}
	}
	slices.Sort(ids)
	writeResponse(w, http.StatusOK, ids)
}

func acknowledgment(id string) Acknowledgment {
	hash := sha256.Sum256([]byte("spanfoundry-receipt:" + id))
	return Acknowledgment{PageID: id, Receipt: hex.EncodeToString(hash[:])}
}

func (r *Receiver) read(id string) (Received, error) {
	f, err := os.Open(filepath.Join(r.dir, id+deliverySuffix))
	if err != nil {
		return Received{}, err
	}
	defer f.Close()
	var stored Received
	err = intake.DecodeJSON(io.LimitReader(f, MaxPayloadBytes+4096), &stored)
	if err != nil {
		return Received{}, err
	}
	if stored.Page.ID != id || stored.Ack != acknowledgment(id) {
		return Received{}, errors.New("receiver identity mismatch")
	}
	if err := stored.Page.Validate(); err != nil {
		return Received{}, err
	}
	return stored, nil
}

func (r *Receiver) syncDir() error {
	parent, err := os.Open(r.dir)
	if err != nil {
		return err
	}
	defer parent.Close()
	return parent.Sync()
}

func (r *Receiver) commit(page Page) (Acknowledgment, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return Acknowledgment{}, false, errors.New("receiver closed")
	}
	prior, err := r.read(page.ID)
	if err == nil {
		return prior.Ack, true, r.syncDir()
	}
	if !errors.Is(err, os.ErrNotExist) {
		return Acknowledgment{}, false, err
	}
	ack := acknowledgment(page.ID)
	tmp, err := os.CreateTemp(r.dir, ".receiving-")
	if err != nil {
		return Acknowledgment{}, false, err
	}
	defer os.Remove(tmp.Name())
	err = json.NewEncoder(tmp).Encode(Received{Page: page, Ack: ack})
	if err == nil {
		err = tmp.Sync()
	}
	if err := errors.Join(err, tmp.Close()); err != nil {
		return Acknowledgment{}, false, err
	}
	if err := os.Rename(tmp.Name(), filepath.Join(r.dir, page.ID+deliverySuffix)); err != nil {
		return Acknowledgment{}, false, err
	}
	if err := r.syncDir(); err != nil {
		return Acknowledgment{}, false, err
	}
	return ack, false, nil
}

func writeResponse(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
