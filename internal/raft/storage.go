package raft

import (
	"fmt"
	"sync"
)

// MemStorage es un Storage en memoria para tests. Todo lo que Save acepta se
// considera durable (modela un fsync completado): una réplica que "cae" y
// "reinicia" en un test se reconstruye con exactamente este contenido.
type MemStorage struct {
	mu       sync.Mutex
	hs       HardState
	entries  []Entry
	saves    int
	failNext error
}

func NewMemStorage() *MemStorage { return &MemStorage{} }

func (s *MemStorage) Load() (HardState, []Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hs, append([]Entry(nil), s.entries...), nil
}

func (s *MemStorage) Save(hs *HardState, truncateFrom uint64, es []Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failNext != nil {
		err := s.failNext
		s.failNext = nil
		return err
	}
	if truncateFrom > 0 {
		if truncateFrom > uint64(len(s.entries))+1 {
			return fmt.Errorf("memstorage: truncado en %d fuera de rango (len=%d)", truncateFrom, len(s.entries))
		}
		s.entries = s.entries[:truncateFrom-1]
	}
	for _, e := range es {
		if e.Index != uint64(len(s.entries))+1 {
			return fmt.Errorf("memstorage: hueco: entrada %d tras %d", e.Index, len(s.entries))
		}
		s.entries = append(s.entries, e)
	}
	if hs != nil {
		s.hs = *hs
	}
	s.saves++
	return nil
}

func (s *MemStorage) Close() error { return nil }

// Snapshot devuelve una copia de lo durable (para tests y comprobadores).
func (s *MemStorage) Snapshot() (HardState, []Entry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hs, append([]Entry(nil), s.entries...)
}

// Saves cuenta los Save que tuvieron éxito (≈ número de fsync).
func (s *MemStorage) Saves() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.saves
}

// FailNextSave hace que el siguiente Save falle con err (inyección de fallo de disco).
func (s *MemStorage) FailNextSave(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failNext = err
}

// DurableView es un Storage cuyo contenido durable se puede inspeccionar
// (tests y comprobadores). MemStorage y FileStorage lo cumplen.
type DurableView interface {
	Storage
	Snapshot() (HardState, []Entry)
}
