// Copyright © 2024 Meroxa, Inc. and Miquido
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
	"fmt"
	"sync"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-elasticsearch/internal/elasticsearch"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

// ErrSourceTornDown is returned by Read once Teardown has closed the record
// channel and the context it was reading with is still live.
var ErrSourceTornDown = errors.New("source is torn down")

type Source struct {
	sdk.UnimplementedSource

	config   Config
	client   elasticsearch.Client
	position *Position

	// ch carries records from the index workers to Read. Open assigns it, and
	// Teardown must not: Teardown closes the channel instead, which is what
	// wakes a Read that is still waiting on it. (Before SDK v0.18.4 the batch
	// middleware did not wait for its read goroutine before calling Teardown,
	// so assigning this field there raced with Read; v0.18.4 waits, but a
	// closed channel is still the simplest way to wake a blocked Read, and the
	// test for the race stays valid.)
	ch chan opencdc.Record
	// stop cancels the workers' context. Teardown calls it so that it is
	// bounded even when the context Open was given is still alive (invariant
	// 7); without it s.wg.Wait() depends on somebody else cancelling first.
	stop context.CancelFunc
	wg   *sync.WaitGroup
	// closeCh closes ch exactly once per Open, and is nil before the first
	// one. It has to be per Open, not per Source: Open assigns a fresh channel
	// on every call, so a guard living as long as the Source would skip the
	// second channel on an Open, Teardown, Open, Teardown sequence and leave a
	// Read blocked on it forever — a pipeline that neither delivers nor fails.
	closeCh *sync.Once
	// failed is closed, with failErr set, when an index worker stops the
	// source at a hit it cannot turn into a record. Read returns failErr from
	// then on. Like ch, both are made per Open by prepareRead.
	failed   chan struct{}
	failErr  error
	failOnce *sync.Once
}

// NewSource initialises a new source.
func NewSource() sdk.Source {
	return sdk.SourceWithMiddleware(newSource())
}

// newSource builds the connector's Source without the SDK middleware, so a
// test can wrap it itself and still look at its state.
func newSource() *Source {
	// A new variable per source: the SDK parses the configuration into the
	// value this points to.
	keyEnabled := false
	return &Source{
		config: Config{
			DefaultSourceMiddleware: sdk.DefaultSourceMiddleware{
				SourceWithSchemaExtraction: sdk.SourceWithSchemaExtraction{
					// Invariant 6: keep the key exactly as earlier releases
					// emitted it. Up to SDK v0.12 the key schema extraction
					// never ran for this source (it implements Read, not
					// ReadN, and the middleware only hooked ReadN), so the key
					// left as structured data with no schema even though the
					// parameter said "true". SDK v0.15 runs it on Read too,
					// which would switch every key to Avro bytes with a
					// "<index>.key" schema. Default to what users actually
					// got; setting it to true opts in to the SDK behavior.
					KeyEnabled: &keyEnabled,
				},
			},
		},
	}
}

// Config returns the source configuration. The SDK parses the connector
// configuration into it and validates it before calling Open.
func (s *Source) Config() sdk.SourceConfig {
	return &s.config
}

// Open parses the position and initializes the iterator.
func (s *Source) Open(ctx context.Context, position opencdc.Position) error {
	sdk.Logger(ctx).Info().Msg("Opening an ElasticSearch Source...")

	var err error
	s.position, err = ParseSDKPosition(position)
	if err != nil {
		return err
	}

	// Initialize Elasticsearch client
	s.client, err = elasticsearch.NewClient(s.config.Version, s.config)
	if err != nil {
		return fmt.Errorf("failed creating client: %w", err)
	}

	// Check the connection
	if err := s.client.Ping(ctx); err != nil {
		return fmt.Errorf("server cannot be pinged: %w", err)
	}

	ctx = s.prepareRead(ctx)

	for index, sort := range s.config.Indexes {
		s.wg.Add(1)
		var init bool
		lastRecordSortID, ok := s.position.IndexPositions[index]
		if !ok {
			// read from scratch
			init = true
		}

		// a new worker for a new index
		NewWorker(ctx, s.client, index, lastRecordSortID, init, s.config.PollingPeriod, s.config.BatchSize, s.wg, s.ch, s.position, sort, s.config.Retries, s.fail)
	}

	return nil
}

// prepareRead sets up everything one Open cycle owns: the record channel, the
// guard that closes it exactly once, the wait group the index workers register
// on, and the context Teardown cancels them with. It returns that context.
//
// Every one of these is per Open, because Open assigns a new channel each
// time. A guard or a wait group that outlived the cycle would make the second
// Teardown of an Open, Teardown, Open, Teardown sequence a no-op against the
// second channel.
// fail records the first error a worker stops the source with and wakes Read.
// Later errors are dropped: the source is already stopping.
func (s *Source) fail(err error) {
	failed, once := s.failed, s.failOnce
	once.Do(func() {
		s.failErr = err
		close(failed)
	})
}

func (s *Source) prepareRead(ctx context.Context) context.Context {
	s.ch = make(chan opencdc.Record, s.config.BatchSize)
	s.closeCh = &sync.Once{}
	s.failed = make(chan struct{})
	s.failErr = nil
	s.failOnce = &sync.Once{}
	s.wg = &sync.WaitGroup{}
	ctx, s.stop = context.WithCancel(ctx)
	return ctx
}

// Read returns the next record.
func (s *Source) Read(ctx context.Context) (opencdc.Record, error) {
	sdk.Logger(ctx).Debug().Msg("Reading a record from ElasticSearch Source...")

	if s == nil || s.ch == nil {
		return opencdc.Record{}, fmt.Errorf("error source not opened for reading")
	}

	select {
	case <-ctx.Done():
		return opencdc.Record{}, ctx.Err()
	case <-s.failed:
		// Invariant 3: a worker stopped at a hit it could not turn into a
		// record. Fail the read rather than deliver what comes after it.
		// Records still in the channel are not acked and are read again after
		// a restart.
		return opencdc.Record{}, s.failErr
	case record, ok := <-s.ch:
		if !ok {
			// Only Teardown closes the channel, and only after the workers
			// have stopped. Report the cancellation rather than a read
			// failure: the SDK's batch collector stashes a connector error and
			// hands it to the engine, and a graceful stop is not one.
			if err := ctx.Err(); err != nil {
				return opencdc.Record{}, err
			}
			return opencdc.Record{}, ErrSourceTornDown
		}
		return record, nil
	}
}

// Ack logs the debug event with the position.
func (s *Source) Ack(ctx context.Context, position opencdc.Position) error {
	sdk.Logger(ctx).Trace().Str("position", string(position)).Msg("got ack")
	return nil
}

// Teardown stops the index workers and closes the record channel. It is safe
// to call without Open, which is what Conduit does when it validates a
// configuration (Configure, then Teardown), and safe to call more than once.
//
// Records still buffered on the channel, and the ones the SDK read but did not
// hand to the engine, are dropped unacked and read again after a restart
// (invariant 3, at-least-once).
func (s *Source) Teardown(ctx context.Context) error {
	sdk.Logger(ctx).Info().Msg("Tearing down the ElasticSearch Source")

	// Cancel first: the workers exit on their context, and without this the
	// wait below would hang whenever the caller keeps Open's context alive.
	if s.stop != nil {
		s.stop()
	}
	if s.wg != nil {
		s.wg.Wait()
	}

	// Closing wakes a Read still blocked on the channel; the field is not
	// reassigned here, see the comment on Source.ch. The guard was made by
	// this Open cycle's prepareRead, so it closes this cycle's channel and a
	// later cycle gets its own. Both are nil before the first Open.
	if s.closeCh != nil {
		ch := s.ch
		s.closeCh.Do(func() { close(ch) })
	}
	return nil
}
