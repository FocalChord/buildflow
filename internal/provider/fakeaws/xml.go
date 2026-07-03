package fakeaws

import (
	"encoding/xml"
	"log/slog"
	"net/http"
)

// ec2Namespace is the XML namespace EC2 ec2query responses declare on their
// root element.
const ec2Namespace = "http://ec2.amazonaws.com/doc/2016-11-15/"

// asgNamespace is the XML namespace Auto Scaling awsQuery responses declare
// on their root element.
const asgNamespace = "http://autoscaling.amazonaws.com/doc/2011-01-01/"

// ec2ErrorXML is the EC2 ec2query error response shape: a bare <Response>
// root (no namespace, no "...Response" action-named element, unlike
// success bodies), an <Errors> set, and an upper-case <RequestID>.
type ec2ErrorXML struct {
	XMLName   xml.Name       `xml:"Response"`
	Errors    ec2ErrorSetXML `xml:"Errors"`
	RequestID string         `xml:"RequestID"`
}

// ec2ErrorSetXML wraps one or more EC2 error entries.
type ec2ErrorSetXML struct {
	Error []ec2ErrorItemXML `xml:"Error"`
}

// ec2ErrorItemXML is a single EC2 error code/message pair.
type ec2ErrorItemXML struct {
	Code    string `xml:"Code"`
	Message string `xml:"Message"`
}

// asgErrorXML is the Auto Scaling awsQuery error response shape: an
// <ErrorResponse> root carrying the namespace, a single <Error> with a
// Sender/Receiver <Type>, and a mixed-case <RequestId> — distinct from
// EC2's all-caps <RequestID>.
type asgErrorXML struct {
	XMLName   xml.Name        `xml:"ErrorResponse"`
	Xmlns     string          `xml:"xmlns,attr"`
	Error     asgErrorItemXML `xml:"Error"`
	RequestID string          `xml:"RequestId"`
}

// asgErrorItemXML is the Auto Scaling error body.
type asgErrorItemXML struct {
	Type    string `xml:"Type"`
	Code    string `xml:"Code"`
	Message string `xml:"Message"`
}

// writeXML marshals v as XML with a standard header, sets the AWS query
// protocol's expected content type and request-ID header, and writes it
// with the given HTTP status. The SDK's own request-ID metadata is read
// from the X-Amzn-Requestid header on success responses, not from a body
// element (verified against the SDK's request ID retriever middleware), so
// this header is set unconditionally. Marshal errors here indicate a bug in
// this package's response structs, not a client-facing condition, so they
// are logged and best-effort reported rather than propagated to a caller
// that has no way to act on them.
func writeXML(w http.ResponseWriter, status int, requestID string, v any) {
	body, err := xml.Marshal(v)
	if err != nil {
		slog.Error("fakeaws: marshal response", "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/xml")
	w.Header().Set("X-Amzn-Requestid", requestID)
	w.WriteHeader(status)
	_, _ = w.Write([]byte(xml.Header))
	_, _ = w.Write(body)
}

// writeEC2Error renders an apiError in the EC2 ec2query error shape.
func writeEC2Error(w http.ResponseWriter, requestID string, apiErr *apiError) {
	writeXML(w, apiErr.status, requestID, ec2ErrorXML{
		Errors:    ec2ErrorSetXML{Error: []ec2ErrorItemXML{{Code: apiErr.code, Message: apiErr.message}}},
		RequestID: requestID,
	})
}

// writeASGError renders an apiError in the Auto Scaling awsQuery error
// shape.
func writeASGError(w http.ResponseWriter, requestID string, apiErr *apiError) {
	writeXML(w, apiErr.status, requestID, asgErrorXML{
		Xmlns:     asgNamespace,
		Error:     asgErrorItemXML{Type: "Sender", Code: apiErr.code, Message: apiErr.message},
		RequestID: requestID,
	})
}
