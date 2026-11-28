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

	// ch carries records from the index workers to Read. It is assigned once,
	// in Open, and never reassigned: with source batching on, the SDK's batch
	// middleware reads through a goroutine of its own and does not join it
	// before calling Teardown (conduit-connector-sdk v0.18.1, source_batch.go:
	// Teardown closes its stop channel and tears the connector down without
	// waiting for runRead to return). Setting this field in Teardown therefore
	// raced with the Read that goroutine was in.
	ch chan opencdc.Record
	// stop cancels the workers' context. Teardown calls it so that it is
	// bounded even when the context Open was given is still alive (invariant
	// 7); without it s.wg.Wait() depends on somebody else cancelling first.
	stop context.CancelFunc
	wg   *sync.WaitGroup
	// closeOnce closes ch at most once: Teardown may run more than once, and
	// may run without Open (Conduit validates a configuration with Configure
	// followed by Teardown).
	closeOnce sync.Once
}

// NewSource initialises a new source.
func NewSource() sdk.Source {
	// A new variable per source: the SDK parses the configuration into the
	// value this points to.
	keyEnabled := false
	return sdk.SourceWithMiddleware(&Source{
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
	})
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

	s.ch = make(chan opencdc.Record, s.config.BatchSize)
	s.wg = &sync.WaitGroup{}

	// The workers get a context Teardown can cancel itself, so waiting for
	// them is bounded whatever the caller does with the one passed here.
	ctx, s.stop = context.WithCancel(ctx)

	for index, sort := range s.config.Indexes {
		s.wg.Add(1)
		var init bool
		lastRecordSortID, ok := s.position.IndexPositions[index]
		if !ok {
			// read from scratch
			init = true
		}

		// a new worker for a new index
		NewWorker(ctx, s.client, index, lastRecordSortID, init, s.config.PollingPeriod, s.config.BatchSize, s.wg, s.ch, s.position, sort, s.config.Retries)
	}

	return nil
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

	// Closing wakes a Read still blocked on the channel. The field itself is
	// never reassigned, see the comment on Source.ch; closing a channel
	// another goroutine is receiving from is what close is for.
	s.closeOnce.Do(func() {
		if s.ch != nil {
			close(s.ch)
		}
	})
	return nil
}
