package engine

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/vfs"
)

// Every store has a random ID, kept in STORE_ID. Sequence numbers mean
// nothing across stores, so a replica checks the ID before trusting them.

func (e *Engine) loadStoreID() error {
	data, err := vfs.ReadFile(e.cfg.FS, filepath.Join(e.cfg.Dir, "STORE_ID"))
	if err == nil && len(strings.TrimSpace(string(data))) > 0 {
		e.storeID = strings.TrimSpace(string(data))
		return nil
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	b := make([]byte, 16)
	rand.Read(b)
	return e.writeStoreID(hex.EncodeToString(b))
}

func (e *Engine) writeStoreID(id string) error {
	f, err := e.cfg.FS.OpenFile(filepath.Join(e.cfg.Dir, "STORE_ID"), os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.Write([]byte(id + "\n")); err != nil {
		return err
	}
	e.storeID = id
	return nil
}

// StoreID identifies the history this engine's sequence numbers belong to.
func (e *Engine) StoreID() string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.storeID
}

// AdoptStoreID joins an engine to another store's history. An engine that
// already holds rows can only join the history it is part of.
func (e *Engine) AdoptStoreID(id string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.storeID == id {
		return nil
	}
	if e.added > 0 {
		return fmt.Errorf("engine: this directory holds store %s, not %s", e.storeID, id)
	}
	return e.writeStoreID(id)
}
