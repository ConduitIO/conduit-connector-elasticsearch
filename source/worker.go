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
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-elasticsearch/internal/elasticsearch"
	"github.com/conduitio/conduit-connector-elasticsearch/internal/elasticsearch/api"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

type Worker struct {
	client           elasticsearch.Client
	index            string
	lastRecordSortID int64
	init             bool
	pollingPeriod    time.Duration
	batchSize        int
	wg               *sync.WaitGroup
	ch               chan opencdc.Record
	position         *Position
	sort             Sort
	retries          int
	// fail stops the source with err: the worker calls it instead of skipping
	// a hit it cannot turn into a record, and returns. Source.Read returns err.
	fail func(err error)
}

// Error codes of a hit the source cannot turn into a record. Each one stops
// the source instead of skipping the hit: the worker sends the next hit's
// position and the search resumes after it, so a skipped hit would never be
// read again (invariant 3).
const (
	// CodePayloadUnencodable: the hit's _source could not be encoded as JSON.
	CodePayloadUnencodable = "elasticsearch.source.payload_unencodable"
	// CodeHitUnsorted: the hit has no sort value, so it has no position.
	CodeHitUnsorted = "elasticsearch.source.hit_unsorted"
	// CodePositionUnencodable: the record's position could not be encoded.
	CodePositionUnencodable = "elasticsearch.source.position_unencodable"
	// CodeSearchFailed: every retry of an index's search failed. The worker
	// used to log and exit, and the index was never read again with no error.
	CodeSearchFailed = "elasticsearch.source.search_failed"
)

// hitError is the error a worker stops the source with. Its text starts with
// the code, which is how Conduit carries a connector's error code.
func hitError(code, index, id, fix string, err error) error {
	if err != nil {
		return fmt.Errorf("%s: index %q, document %q: %w. Fix: %s", code, index, id, err, fix)
	}
	return fmt.Errorf("%s: index %q, document %q. Fix: %s", code, index, id, fix)
}

// NewWorker create a new worker goroutine and starts polling elasticsearch for new records.
func NewWorker(
	ctx context.Context,
	client elasticsearch.Client,
	index string,
	lastRecordSortID int64,
	init bool,
	pollingPeriod time.Duration,
	batchSize int,
	wg *sync.WaitGroup,
	ch chan opencdc.Record,
	position *Position,
	sort Sort,
	retries int,
	fail func(err error),
) {
	worker := &Worker{
		client:           client,
		index:            index,
		lastRecordSortID: lastRecordSortID,
		init:             init,
		pollingPeriod:    pollingPeriod,
		batchSize:        batchSize,
		wg:               wg,
		ch:               ch,
		position:         position,
		sort:             sort,
		retries:          retries,
		fail:             fail,
	}

	go worker.start(ctx)
}

// start polls elasticsearch for new records and writes it into the source channel.
func (w *Worker) start(ctx context.Context) {
	defer w.wg.Done()

	retries := w.retries

	for {
		request := &api.SearchRequest{
			Index:  w.index,
			Size:   &w.batchSize,
			SortBy: w.sort.SortBy,
			Order:  w.sort.SortOrder,
		}
		if w.init {
			request.SearchAfter = []int64{}
		} else {
			request.SearchAfter = []int64{w.lastRecordSortID}
		}

		response, err := w.client.Search(ctx, request)
		if err != nil && ctx.Err() != nil {
			// Teardown cancels the context the source was opened with (SDK
			// v0.18.4), so a search that was in flight then fails with the
			// cancellation. That is a stop, not a search failure: reporting
			// it through fail would hand Read, and through it the engine, a
			// CodeSearchFailed error on every graceful stop with retries 0.
			sdk.Logger(ctx).Debug().Msg("worker shutting down...")
			return
		}
		if err != nil || len(response.Hits.Hits) == 0 {
			if err != nil && retries > 0 {
				retries--
			} else if err != nil && retries == 0 {
				// Invariant 3: an index whose search keeps failing is not
				// read again, so stop the source instead of exiting quietly
				// and leaving the other indexes to run on without it.
				// guard: search-failed-fails-closed tests=^TestWorker_SearchRetriesExhaustedFailsClosed$
				w.fail(fmt.Errorf("%s: index %q: search failed after %d retries: %w. Fix: check that the index exists and the cluster is reachable, or raise retries", CodeSearchFailed, w.index, w.retries, err))
				return
			}

			select {
			case <-ctx.Done():
				sdk.Logger(ctx).Debug().Msg("worker shutting down...")
				return

			case <-time.After(w.pollingPeriod):
				if err != nil {
					sdk.Logger(ctx).Err(err).Msg("error searching, retrying...")
				} else {
					sdk.Logger(ctx).Debug().Msg("no records found, continuing polling...")
				}
				continue
			}
		}

		if retries < w.retries {
			retries = w.retries
		}

		w.init = false

		if err := w.handleResponse(ctx, response); err != nil {
			w.fail(err)
			return
		}
	}
}

// handleResponse turns each hit into a record and sends it to the channel. It
// returns an error, and sends nothing more, at a hit it cannot turn into a
// record; the records before it were sent and keep their positions.
func (w *Worker) handleResponse(ctx context.Context, response *api.SearchResponse) error {
	for _, hit := range response.Hits.Hits {
		metadata := opencdc.Metadata{
			opencdc.MetadataCollection: hit.Index,
		}
		metadata.SetCreatedAt(time.Now().UTC())

		// Invariant 3: a hit that cannot become a record stops the source. It
		// used to be skipped with a log line; the next hit's position then
		// moved this index past it, and the search never returned it again.
		payload, err := json.Marshal(hit.Source)
		if err != nil {
			// guard: payload-unencodable-fails-closed tests=^TestWorker_UnusableHitFailsClosed$
			return hitError(CodePayloadUnencodable, hit.Index, hit.ID,
				"the document cannot be encoded as JSON; report it with the document's _source", err)
		}

		if len(hit.Sort) == 0 {
			// guard: hit-unsorted-fails-closed tests=^TestWorker_UnusableHitFailsClosed$
			return hitError(CodeHitUnsorted, hit.Index, hit.ID,
				"the search returned the hit without a sort value; check that the index's sort field holds a number on every document", nil)
		}

		// Invariant 3: the position this record carries accounts for the
		// records already sent plus this one, and the shared position is
		// advanced only once the send below succeeded. Marshalling the shared
		// position after updating it let a concurrent worker's update, for a
		// record still blocked on the send, into this record's position; the
		// engine persisting this record's position then resumed that index
		// past a record it never received. With the SDK's default source
		// batching the engine persists one position per batch, which made the
		// window wider, but the skip was there at one record per read too.
		sdkPosition, err := w.position.snapshotWith(hit.Index, hit.Sort[0])
		if err != nil {
			// guard: position-unencodable-fails-closed tests=^TestWorker_UnusableHitFailsClosed$
			return hitError(CodePositionUnencodable, hit.Index, hit.ID,
				"the source position could not be encoded; report it", err)
		}

		key := make(opencdc.StructuredData)
		key["id"] = hit.ID

		record := sdk.Util.Source.NewRecordCreate(sdkPosition, metadata, key, opencdc.RawData(payload))

		select {
		case w.ch <- record:
			w.lastRecordSortID = hit.Sort[0]
			// The record is on the channel, so it is ordered before anything
			// another worker sends from here on: publishing it to the shared
			// position cannot make another record's position claim a record
			// that was not sent.
			w.position.update(hit.Index, hit.Sort[0])

		case <-ctx.Done():
			sdk.Logger(ctx).Debug().Msg("worker shutting down...")
			return nil
		}
	}
	return nil
}
