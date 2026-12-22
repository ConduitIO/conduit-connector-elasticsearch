// Copyright © 2026 Meroxa, Inc. and Miquido
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package source

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/config"
	"github.com/conduitio/conduit-connector-protocol/pconnector"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

// teardownBound is how long Teardown may take in these tests. The SDK gives a
// connector 30 s before it returns sdk.source.reader_not_stopped and skips the
// connector's Teardown; the bound here is far below it, and below the 5 s
// timeout Client.Search puts on a request, so a Search that ignored the
// context could not hide behind that timeout.
const teardownBound = 3 * time.Second

// fakeElasticsearch serves just enough of the API for a v8 client: the ping
// (HEAD /) and the search. Each can be made to hang until the client gives up
// the request, which is what a server that accepts a connection and stops
// answering looks like.
func fakeElasticsearch(t *testing.T, hangPing, hangSearch bool) *httptest.Server {
	t.Helper()
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body) // lets the server notice a closed connection
		w.Header().Set("X-Elastic-Product", "Elasticsearch")
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodHead:
			if hangPing {
				select {
				case <-r.Context().Done():
				case <-release:
				}
				return
			}
		case strings.HasSuffix(r.URL.Path, "/_search"):
			if hangSearch {
				select {
				case <-r.Context().Done():
				case <-release:
				}
				return
			}
			_, _ = w.Write([]byte(`{"hits":{"hits":[]}}`))
		}
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) }) // runs before srv.Close
	return srv
}

// harness is the connector behind the SDK's real middleware chain, which is
// where Teardown cancels the Open ctx and waits for Open and the read-ahead
// goroutine. The plugin adapter is used only to parse the configuration the
// way the engine does (its Teardown would queue behind a blocked Open).
type harness struct {
	plugin pconnector.SourcePlugin
	src    sdk.Source
	inner  *Source
}

func newHarness(t *testing.T, srv *httptest.Server) *harness {
	t.Helper()
	inner := newSource()
	src := sdk.SourceWithMiddleware(inner)
	// The parameters, with their defaults, come from the connector's own spec.
	specYAML, err := os.ReadFile("../connector.yaml")
	if err != nil {
		t.Fatalf("reading connector.yaml: %v", err)
	}
	spec := sdk.YAMLSpecification(string(specYAML), "v0.0.0-test")()
	plugin := sdk.NewSourcePlugin(src, pconnector.PluginConfig{}, spec.SourceParams)
	_, err = plugin.Configure(context.Background(), pconnector.SourceConfigureRequest{Config: config.Config{
		"version":            "8",
		"host":               srv.URL,
		"indexes.idx.sortBy": "_seq_no",
		"pollingPeriod":      "20ms",
	}})
	if err != nil {
		t.Fatalf("Configure: %v", err)
	}
	return &harness{plugin: plugin, src: src, inner: inner}
}

func (h *harness) open(ctx context.Context) error {
	return h.src.Open(ctx, nil)
}

// waitForStack waits until some goroutine's stack contains every one of subs,
// so a test cannot pass because the goroutine it means to interrupt is
// somewhere else.
func waitForStack(t *testing.T, subs ...string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		buf := make([]byte, 1<<20)
		buf = buf[:runtime.Stack(buf, true)]
		for _, g := range strings.Split(string(buf), "\n\n") {
			ok := true
			for _, s := range subs {
				if !strings.Contains(g, s) {
					ok = false
					break
				}
			}
			if ok {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no goroutine is blocked in %v; the case does not exercise it", subs)
}

func (h *harness) teardownWithin(t *testing.T) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		done <- h.src.Teardown(context.Background())
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Teardown: %v", err)
		}
	case <-time.After(teardownBound):
		t.Fatalf("Teardown did not return within %v", teardownBound)
	}
}

func (h *harness) assertOpenAfterTeardownFails(t *testing.T) {
	t.Helper()
	if err := h.open(context.Background()); err == nil {
		t.Error("Open after Teardown returned nil, want an error")
	}
}

// TestTeardown_WithoutOpen: Conduit calls Configure and Teardown with no Open
// when it validates a configuration.
func TestTeardown_WithoutOpen(t *testing.T) {
	srv := fakeElasticsearch(t, false, false)
	h := newHarness(t, srv)
	h.teardownWithin(t)
	h.assertOpenAfterTeardownFails(t)
}

// TestTeardown_WhileOpenBlocked: Open is in the ping and the server does not
// answer. Teardown cancels the Open ctx and must return, and Open must too.
func TestTeardown_WhileOpenBlocked(t *testing.T) {
	srv := fakeElasticsearch(t, true, false)
	h := newHarness(t, srv)

	openErr := make(chan error, 1)
	go func() { openErr <- h.open(context.Background()) }()
	waitForStack(t, "source.(*Source).Open", "Ping")

	h.teardownWithin(t)
	select {
	case err := <-openErr:
		if err == nil {
			t.Error("Open returned nil after its ping was cancelled")
		}
	case <-time.After(teardownBound):
		t.Fatal("Open did not return after Teardown")
	}
	h.assertOpenAfterTeardownFails(t)
}

// TestTeardown_WhileReadBlocked: the index is empty, so Read waits for a
// record while the worker polls.
func TestTeardown_WhileReadBlocked(t *testing.T) {
	srv := fakeElasticsearch(t, false, false)
	h := newHarness(t, srv)
	if err := h.open(context.Background()); err != nil {
		t.Fatalf("Open: %v", err)
	}

	readErr := make(chan error, 1)
	go func() {
		_, err := h.src.ReadN(context.Background(), 1)
		readErr <- err
	}()
	waitForStack(t, "source.(*Source).Read")

	h.teardownWithin(t)
	select {
	case err := <-readErr:
		if err == nil {
			t.Error("ReadN returned nil after Teardown")
		}
	case <-time.After(teardownBound):
		t.Fatal("ReadN did not return after Teardown")
	}
	if h.inner.failErr != nil {
		t.Errorf("a graceful Teardown left the source failed: %v", h.inner.failErr)
	}
	h.assertOpenAfterTeardownFails(t)
}

// TestTeardown_WhileSearchBlocked: the worker is in a search the server never
// answers, with retries 0. Teardown cancels the Open ctx the worker holds;
// the search then fails with that cancellation, and it must not be reported as
// elasticsearch.source.search_failed.
func TestTeardown_WhileSearchBlocked(t *testing.T) {
	srv := fakeElasticsearch(t, false, true)
	h := newHarness(t, srv)
	if err := h.open(context.Background()); err != nil {
		t.Fatalf("Open: %v", err)
	}

	readErr := make(chan error, 1)
	go func() {
		_, err := h.src.ReadN(context.Background(), 1)
		readErr <- err
	}()
	waitForStack(t, "source.(*Worker).start", "(*Client).Search")

	h.teardownWithin(t)
	select {
	case err := <-readErr:
		if err != nil && strings.Contains(err.Error(), CodeSearchFailed) {
			t.Errorf("ReadN reported the stop as a search failure: %v", err)
		}
	case <-time.After(teardownBound):
		t.Fatal("ReadN did not return after Teardown")
	}
	if h.inner.failErr != nil {
		t.Errorf("a search cancelled by Teardown was reported as a failure: %v", h.inner.failErr)
	}
	h.assertOpenAfterTeardownFails(t)
}
