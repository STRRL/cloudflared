package proxy

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"

	"github.com/cloudflare/cloudflared/config"
	cfdflow "github.com/cloudflare/cloudflared/flow"
	"github.com/cloudflare/cloudflared/ingress"
	"github.com/cloudflare/cloudflared/tracing"
)

func TestProxyHTTPPreservesNoBody(t *testing.T) {
	t.Parallel()

	var observedContentLength int64 = -2
	var observedTransferEncoding []string
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		observedContentLength = r.ContentLength
		observedTransferEncoding = r.TransferEncoding
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(origin.Close)

	log := zerolog.Nop()
	rules, err := ingress.ParseIngress(&config.Configuration{
		Ingress: []config.UnvalidatedIngressRule{
			{Service: origin.URL},
		},
	})
	require.NoError(t, err)
	require.NoError(t, rules.StartOrigins(&log, t.Context().Done()))

	p := NewOriginProxy(rules, nil, nil, cfdflow.NewLimiter(0), &log)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, origin.URL+"/empty", http.NoBody)
	require.NoError(t, err)
	req.Host = "example.com"

	rw := newMockHTTPRespWriter()
	err = p.ProxyHTTP(rw, tracing.NewTracedHTTPRequest(req, 0, &log), false)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, rw.Code)
	require.Equal(t, int64(0), observedContentLength)
	require.Empty(t, observedTransferEncoding)
}
