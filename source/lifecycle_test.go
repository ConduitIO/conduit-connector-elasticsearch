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
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
)

// opened wires a Source the way Open does, without an Elasticsearch server:
// the record channel, the cancel function for the workers and the wait group
// they are registered on. It also registers one goroutine that stands in for
// an index worker, which only returns when its context is cancelled.
func opened(t *testing.T, buffer int) (*Source, context.Context) {
	t.Helper()

	s := &Source{position: NewPosition()}
	s.ch = make(chan opencdc.Record, buffer)
	s.wg = &sync.WaitGroup{}

	workerCtx, stop := context.WithCancel(context.Background())
	s.stop = stop

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		<-workerCtx.Done()
	}()

	return s, workerCtx
}

// TestSource_TeardownWithoutOpen covers the configuration-validation path:
// Conduit calls Configure and then Teardown, with no Open in between, so the
// channel and the wait group are nil. Teardown used to wait on a nil
// *sync.WaitGroup and close a nil channel, which panicked the plugin.
func TestSource_TeardownWithoutOpen(t *testing.T) {
	s := &Source{}
	if err := s.Teardown(context.Background()); err != nil {
		t.Fatalf("Teardown without Open: %v", err)
	}
	// Twice: Teardown may be called from any state, more than once.
	if err := s.Teardown(context.Background()); err != nil {
		t.Fatalf("second Teardown without Open: %v", err)
	}
}

// TestSource_TeardownDuringRead is the regression test for the data race that
// source batching exposes. With sdk.batch.* on, the SDK's batch middleware
// calls Read from a goroutine of its own and does not join it before calling
// the connector's Teardown (conduit-connector-sdk v0.18.1, source_batch.go:
// Teardown closes its stop channel and tears down). Teardown used to assign
// s.ch = nil, which races with the receive in Read; run under -race this test
// fails without the fix.
func TestSource_TeardownDuringRead(t *testing.T) {
	for range 50 {
		s, _ := opened(t, 1)

		readCtx, cancelRead := context.WithCancel(context.Background())

		done := make(chan struct{})
		go func() {
			defer close(done)
			// Returns when Teardown closes the channel, or when the read
			// context is cancelled. Either way it must not race and must not
			// panic; the records it did not return are unacked and replay.
			_, _ = s.Read(readCtx)
		}()

		if err := s.Teardown(context.Background()); err != nil {
			t.Fatalf("Teardown: %v", err)
		}

		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("Read did not return after Teardown")
		}
		cancelRead()
	}
}

// TestSource_TeardownCancelsWorkers pins invariant 7: Teardown is bounded on
// its own. It cancels the workers' context rather than relying on the caller
// to cancel the context Open was given first, which the SDK adapter happens
// to do but the acceptance harness and an embedding engine need not.
func TestSource_TeardownCancelsWorkers(t *testing.T) {
	s, workerCtx := opened(t, 1)

	done := make(chan error, 1)
	go func() { done <- s.Teardown(context.Background()) }()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Teardown: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Teardown did not return: it waited for a worker nobody cancelled")
	}

	if workerCtx.Err() == nil {
		t.Fatal("Teardown returned without cancelling the workers' context")
	}

	// The channel is closed, so a Read still blocked on it wakes up.
	if _, ok := <-s.ch; ok {
		t.Fatal("channel should be closed and empty")
	}
}

// TestSource_ReadAfterTeardownReportsCancellation keeps a graceful stop from
// looking like a connector error. The SDK's batch collector stashes an error
// the connector returns and hands it to the engine after flushing what it
// collected, so "error reading data" on a closed channel would surface a
// failure where there is none.
func TestSource_ReadAfterTeardownReportsCancellation(t *testing.T) {
	s, _ := opened(t, 1)
	if err := s.Teardown(context.Background()); err != nil {
		t.Fatalf("Teardown: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.Read(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Read with a cancelled context: got %v, want context.Canceled", err)
	}

	if _, err := s.Read(context.Background()); !errors.Is(err, ErrSourceTornDown) {
		t.Fatalf("Read after Teardown: got %v, want ErrSourceTornDown", err)
	}
}
