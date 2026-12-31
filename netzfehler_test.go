package orm

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"testing"
)

// Ein Lesefehler eines Werts ist kein Verbindungsfehler, auch wenn er net.Error ist.
func TestLesefehlerEinesWertsIstKeinVerbindungsfehler(t *testing.T) {
	t.Parallel()
	_, _, cidr := net.ParseCIDR("10.0.0.0/99")
	adresse := &url.Error{Op: "parse", URL: "x", Err: errors.New("unlesbar")}
	for _, err := range []error{cidr, fmt.Errorf("Upcaster: %w", adresse)} {
		if isUnavailable(err) || !isAggregateError(aggregateFault(err)) {
			t.Errorf("%v gilt als Verbindungsfehler", err)
		}
	}
	for _, err := range []error{
		&net.OpError{Op: "read", Err: errors.New("Verbindung zurückgesetzt")},
		&net.DNSError{Err: "no such host"},
		context.DeadlineExceeded,
	} {
		if !isUnavailable(err) || isAggregateError(aggregateFault(err)) {
			t.Errorf("%v gilt nicht als Verbindungsfehler", err)
		}
	}
}
