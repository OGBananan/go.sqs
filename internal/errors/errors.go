package errors

import "fmt"

// Error codes as defined by the specification
var (
	// ErrQueueNotFound is returned when a queue does not exist
	ErrQueueNotFound = &QueueError{Code: "QueueNotFound", Message: "The specified queue does not exist"}

	// ErrQueueAlreadyExists is returned when trying to create a duplicate queue
	ErrQueueAlreadyExists = &QueueError{Code: "QueueAlreadyExists", Message: "A queue with this name already exists"}

	// ErrInvalidReceiptHandle is returned when a receipt handle is invalid or expired
	ErrInvalidReceiptHandle = &QueueError{Code: "ReceiptHandleIsInvalid", Message: "The receipt handle is invalid or expired"}

	// ErrMessageNotFound is returned when a message cannot be found
	ErrMessageNotFound = &QueueError{Code: "MessageNotFound", Message: "The specified message does not exist"}
)

// QueueError represents a queue operation error
type QueueError struct {
	Code    string
	Message string
}

func (e *QueueError) Error() string {
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

// IsQueueError checks if an error is a QueueError
func IsQueueError(err error) bool {
	_, ok := err.(*QueueError)
	return ok
}

