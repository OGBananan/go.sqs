package queue

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync"

	"go.sqs/internal/models"
)

// Manager manages all queues and their lifecycle.
// It provides thread-safe operations on queues and messages.
type Manager struct {
	mu     sync.RWMutex
	queues map[string]*models.Queue
}

// NewManager creates a new queue manager
func NewManager() *Manager {
	return &Manager{
		queues: make(map[string]*models.Queue),
	}
}

// generateID generates a unique identifier
func generateID() string {
	b := make([]byte, 16)
	rand.Read(b)
	return hex.EncodeToString(b)
}

// generateReceiptHandle generates a unique receipt handle
func generateReceiptHandle() string {
	return fmt.Sprintf("receipt-%s", generateID())
}
