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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-elasticsearch/internal/elasticsearch"
	"github.com/conduitio/conduit-connector-elasticsearch/internal/elasticsearch/api"
)

// TestWorker_UnusableHitFailsClosed: a hit the worker cannot turn into a
// record used to be skipped with a log line. The next hit's position then
// moved the index past it and the search never returned it again: a record
// lost without an error. Each case puts the unusable hit between two good
// ones. The worker must send the first, stop with the code, send nothing
// after, and leave the index's shared position at the first hit.
func TestWorker_UnusableHitFailsClosed(t *testing.T) {
	tests := []struct {
		name  string
		code  string
		spoil func(t *testing.T, hitIndex int, resp *api.SearchResponse) (restore func())
	}{
		{
			name: "payload that does not encode",
			code: CodePayloadUnencodable,
			spoil: func(_ *testing.T, i int, resp *api.SearchResponse) func() {
				resp.Hits.Hits[i].Source = map[string]any{"v": make(chan int)}
				return func() {}
			},
		},
		{
			name: "hit without a sort value",
			code: CodeHitUnsorted,
			spoil: func(_ *testing.T, i int, resp *api.SearchResponse) func() {
				resp.Hits.Hits[i].Sort = nil
				return func() {}
			},
		},
		{
			name: "position that does not encode",
			code: CodePositionUnencodable,
			spoil: func(_ *testing.T, i int, _ *api.SearchResponse) func() {
				prev := marshalPosition
				calls := 0
				marshalPosition = func(p *Position) ([]byte, error) {
					calls++
					if calls == i+1 {
						return nil, errors.New("injected")
					}
					return prev(p)
				}
				return func() { marshalPosition = prev }
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			resp := response(t, "idx", 10, 20, 30)
			restore := tt.spoil(t, 1, resp)
			defer restore()

			ch := make(chan opencdc.Record, 3)
			pos := NewPosition()
			w := &Worker{index: "idx", ch: ch, position: pos, batchSize: 3}

			err := w.handleResponse(ctx, resp)
			if err == nil {
				t.Fatal("handleResponse returned nil at an unusable hit; it must stop the source")
			}
			if !strings.HasPrefix(err.Error(), tt.code+": ") {
				t.Fatalf("error %q does not start with %q", err, tt.code)
			}
			if !strings.Contains(err.Error(), `document "20"`) {
				t.Errorf("error %q does not name the document", err)
			}

			close(ch)
			var sent []int64
			for rec := range ch {
				sent = append(sent, sortID(t, rec))
			}
			if len(sent) != 1 || sent[0] != 10 {
				t.Fatalf("sent %v, want only [10]: nothing after the unusable hit may be sent", sent)
			}
			if got := pos.IndexPositions["idx"]; got != 10 {
				t.Errorf("shared position of idx is %d, want 10 (not past the unusable hit)", got)
			}
		})
	}
}

// TestSource_ReadReturnsWorkerFailure: once a worker stops the source, Read
// returns its error, and keeps returning it. Records the worker sent before
// the unusable hit may still be read first; their positions do not reach past
// it.
func TestSource_ReadReturnsWorkerFailure(t *testing.T) {
	s, _ := opened(t, 4)
	t.Cleanup(func() { _ = s.Teardown(context.Background()) })

	want := errors.New(CodeHitUnsorted + ": index \"idx\", document \"20\". Fix: test")
	s.fail(want)
	s.fail(errors.New("a later failure is dropped"))

	for i := 0; i < 2; i++ {
		_, err := s.Read(context.Background())
		if !errors.Is(err, want) {
			t.Fatalf("Read %d returned %v, want %v", i, err, want)
		}
	}
}

// failingSearch is an Elasticsearch client whose every search fails.
type failingSearch struct {
	elasticsearch.Client
	err error
}

func (c failingSearch) Search(context.Context, *api.SearchRequest) (*api.SearchResponse, error) {
	return nil, c.err
}

// TestWorker_SearchRetriesExhaustedFailsClosed: a worker whose search failed
// on every retry used to log and exit. Its index was then never read again
// while the source kept running, with no error. It must stop the source with
// a coded error naming the index and the last search error.
func TestWorker_SearchRetriesExhaustedFailsClosed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	searchErr := errors.New("index_not_found_exception")
	failed := make(chan error, 1)
	var wg sync.WaitGroup
	wg.Add(1)
	w := &Worker{
		client:        failingSearch{err: searchErr},
		index:         "idx",
		init:          true,
		pollingPeriod: time.Millisecond,
		batchSize:     1,
		wg:            &wg,
		ch:            make(chan opencdc.Record, 1),
		position:      NewPosition(),
		retries:       2,
		fail:          func(err error) { failed <- err },
	}
	go w.start(ctx)

	select {
	case err := <-failed:
		if !strings.HasPrefix(err.Error(), CodeSearchFailed+": ") {
			t.Fatalf("error %q does not start with %q", err, CodeSearchFailed)
		}
		if !strings.Contains(err.Error(), `index "idx"`) {
			t.Errorf("error %q does not name the index", err)
		}
		if !errors.Is(err, searchErr) {
			t.Errorf("error %q does not wrap the search error", err)
		}
	case <-ctx.Done():
		t.Fatal("the worker stopped retrying without failing the source")
	}
	wg.Wait()
}
