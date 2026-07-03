package fakeaws

import (
	"net/http"
)

// actionFunc implements one AWS Action. It receives the parsed request form
// and the fresh request ID already allocated for this call, and returns
// either a ready-to-marshal success response body or an apiError. Handlers
// lock s.mu themselves for the duration of their state access.
type actionFunc func(s *Server, f *form, requestID string) (any, *apiError)

// ec2Actions maps EC2 Action form values to their handlers.
var ec2Actions = map[string]actionFunc{
	"CreateFleet":             (*Server).handleCreateFleet,
	"DescribeInstances":       (*Server).handleDescribeInstances,
	"TerminateInstances":      (*Server).handleTerminateInstances,
	"StopInstances":           (*Server).handleStopInstances,
	"StartInstances":          (*Server).handleStartInstances,
	"ModifyInstanceAttribute": (*Server).handleModifyInstanceAttribute,
	"CreateTags":              (*Server).handleCreateTags,
	"DescribeInstanceStatus":  (*Server).handleDescribeInstanceStatus,
}

// asgActions maps Auto Scaling Action form values to their handlers.
var asgActions = map[string]actionFunc{
	"CreateAutoScalingGroup":              (*Server).handleCreateAutoScalingGroup,
	"DescribeAutoScalingGroups":           (*Server).handleDescribeAutoScalingGroups,
	"SetDesiredCapacity":                  (*Server).handleSetDesiredCapacity,
	"SetInstanceProtection":               (*Server).handleSetInstanceProtection,
	"TerminateInstanceInAutoScalingGroup": (*Server).handleTerminateInstanceInAutoScalingGroup,
}

// Handler returns an http.Handler serving both the EC2 and Auto Scaling
// query protocols. The SDK always POSTs to "/" and identifies the operation
// via the "Action" form field, so this handler routes on that field and
// ignores the request path entirely.
func (s *Server) Handler() http.Handler {
	return http.HandlerFunc(s.serveHTTP)
}

func (s *Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		http.Error(w, "fakeaws: malformed request body", http.StatusBadRequest)
		return
	}
	action := r.PostForm.Get("Action")
	f := newForm(r.PostForm)
	requestID := s.recordCall(action)

	if fn, ok := ec2Actions[action]; ok {
		if apiErr := s.checkThrottle(action, true); apiErr != nil {
			writeEC2Error(w, requestID, apiErr)
			return
		}
		body, apiErr := fn(s, f, requestID)
		if apiErr != nil {
			writeEC2Error(w, requestID, apiErr)
			return
		}
		writeXML(w, http.StatusOK, requestID, body)
		return
	}

	if fn, ok := asgActions[action]; ok {
		if apiErr := s.checkThrottle(action, false); apiErr != nil {
			writeASGError(w, requestID, apiErr)
			return
		}
		body, apiErr := fn(s, f, requestID)
		if apiErr != nil {
			writeASGError(w, requestID, apiErr)
			return
		}
		writeXML(w, http.StatusOK, requestID, body)
		return
	}

	http.Error(w, "fakeaws: unknown Action "+action, http.StatusBadRequest)
}

// recordCall bumps the call counter for action and returns a fresh request
// ID for this call.
func (s *Server) recordCall(action string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.w.callCounts[action]++
	return s.nextRequestID()
}

// checkThrottle consumes one scripted ThrottleNext count for action, if
// any remain, and returns the appropriate family's throttling apiError.
// ec2Family selects between EC2's RequestLimitExceeded (HTTP 503) and Auto
// Scaling's Throttling (HTTP 503) error codes.
func (s *Server) checkThrottle(action string, ec2Family bool) *apiError {
	s.mu.Lock()
	defer s.mu.Unlock()
	remaining := s.w.throttleRemaining[action]
	if remaining <= 0 {
		return nil
	}
	s.w.throttleRemaining[action] = remaining - 1
	if ec2Family {
		return newAPIError(http.StatusServiceUnavailable, codeRequestLimitExceeded, "Request limit exceeded (scripted fault)")
	}
	return newAPIError(http.StatusServiceUnavailable, codeThrottling, "Rate exceeded (scripted fault)")
}
