package models

import "time"

// Message represents a message in the queue with its lifecycle state.
// This is the logical data model as specified in the spec.
type Message struct {
	// ID is the unique identifier for this message (immutable)
	ID string

	// Body is the opaque payload
	Body []byte

	// ReceiveCount increments on each receive attempt
	ReceiveCount int

	// VisibleAt is when the message becomes visible again after visibility timeout
	VisibleAt time.Time

	// ReceiptHandle is valid only while the message is invisible
	// It authorizes deletion or visibility change for a specific receive attempt
	ReceiptHandle string
}

// IsVisible returns true if the message is currently visible (can be received)
func (m *Message) IsVisible(now time.Time) bool {
	return m.VisibleAt.Before(now) || m.VisibleAt.Equal(now)
}

// IsInvisible returns true if the message is currently invisible (being processed)
func (m *Message) IsInvisible(now time.Time) bool {
	return !m.IsVisible(now)
}

