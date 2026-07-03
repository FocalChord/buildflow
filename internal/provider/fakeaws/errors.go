package fakeaws

import "fmt"

// Well-known AWS error codes this server emits. Names match the real API
// exactly since callers (including the SDK's own retry classifier) branch
// on them.
const (
	codeInsufficientInstanceCapacity = "InsufficientInstanceCapacity"
	codeInvalidInstanceIDNotFound    = "InvalidInstanceID.NotFound"
	codeIncorrectInstanceState       = "IncorrectInstanceState"
	codeRequestLimitExceeded         = "RequestLimitExceeded" // EC2-family throttling
	codeThrottling                   = "Throttling"           // Auto Scaling-family throttling
	codeValidationError              = "ValidationError"
)

// apiError is an AWS-protocol error carrying an HTTP status plus the
// provider's own error code and message. The top-level handler renders it
// into the EC2 or Auto Scaling error XML shape depending on which API
// surface produced it.
type apiError struct {
	status  int
	code    string
	message string
}

// Error implements the error interface.
func (e *apiError) Error() string {
	return fmt.Sprintf("%s (%d): %s", e.code, e.status, e.message)
}

// newAPIError constructs an apiError with the given HTTP status, AWS error
// code, and human-readable message.
func newAPIError(status int, code, message string) *apiError {
	return &apiError{status: status, code: code, message: message}
}
