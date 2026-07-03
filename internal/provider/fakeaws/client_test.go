package fakeaws

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/autoscaling"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/smithy-go"
)

// testConfig returns an aws.Config pointed at the given base URL with
// static dummy credentials and a fast, bounded retryer: no real cloud
// credentials are needed for any of this package's tests, and the
// throttle-retry contract test needs quick backoff so it doesn't take
// anywhere near the wall-clock time real AWS backoff would.
func testConfig() aws.Config {
	return aws.Config{
		Region:      "us-test-1",
		Credentials: credentials.NewStaticCredentialsProvider("AKIAFAKEFAKEFAKEFAKE", "fakesecret", ""),
		Retryer: func() aws.Retryer {
			return retry.NewStandard(func(o *retry.StandardOptions) {
				o.MaxAttempts = 5
				o.Backoff = retry.NewExponentialJitterBackoff(20 * time.Millisecond)
			})
		},
	}
}

// newEC2Client returns an ec2.Client whose requests are routed to s.
func newEC2Client(t *testing.T, s *Server) *ec2.Client {
	t.Helper()
	url := s.URL()
	return ec2.NewFromConfig(testConfig(), func(o *ec2.Options) {
		o.BaseEndpoint = aws.String(url)
	})
}

// newASGClient returns an autoscaling.Client whose requests are routed to s.
func newASGClient(t *testing.T, s *Server) *autoscaling.Client {
	t.Helper()
	url := s.URL()
	return autoscaling.NewFromConfig(testConfig(), func(o *autoscaling.Options) {
		o.BaseEndpoint = aws.String(url)
	})
}

// newTestServer starts a fresh fake AWS server with zero boot latency
// (tests that need to observe the pending state explicitly override this)
// and registers cleanup.
func newTestServer(t *testing.T) *Server {
	t.Helper()
	s := New(WithBootLatency(0))
	s.Start()
	t.Cleanup(s.Close)
	return s
}

// testContext returns a context bounded well under the test's own timeout,
// so a stuck poll loop fails fast instead of hanging the suite.
func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// errAWSCode extracts the AWS error code (e.g. "IncorrectInstanceState")
// from an error returned by an aws-sdk-go-v2 client call, or "" if err
// doesn't carry one.
func errAWSCode(err error) string {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		return apiErr.ErrorCode()
	}
	return ""
}
