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
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-elasticsearch/internal/elasticsearch/api"
)

// response builds a search response for index with one hit per sort ID. It
// goes through JSON so the test uses the same shape Elasticsearch returns.
func response(t *testing.T, index string, sortIDs ...int64) *api.SearchResponse {
	t.Helper()

	hits := make([]map[string]any, 0, len(sortIDs))
	for _, id := range sortIDs {
		hits = append(hits, map[string]any{
			"_index":  index,
			"_id":     fmt.Sprint(id),
			"_source": map[string]any{"v": id},
			"sort":    []int64{id},
		})
	}
	raw, err := json.Marshal(map[string]any{"hits": map[string]any{"hits": hits}})
	if err != nil {
		t.Fatal(err)
	}

	var resp api.SearchResponse
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Hits.Hits) != len(sortIDs) {
		t.Fatalf("built %d hits, want %d", len(resp.Hits.Hits), len(sortIDs))
	}
	return &resp
}

// sortID reads back the sort ID response put in the hit's _id.
func sortID(t *testing.T, rec opencdc.Record) int64 {
	t.Helper()

	key, ok := rec.Key.(opencdc.StructuredData)
	if !ok {
		t.Fatalf("key is %T, want opencdc.StructuredData", rec.Key)
	}
	var id int64
	if _, err := fmt.Sscan(fmt.Sprint(key["id"]), &id); err != nil {
		t.Fatalf("key id %v: %v", key["id"], err)
	}
	return id
}

// TestWorker_PositionNotPublishedBeforeSend pins the ordering the shared
// position depends on: a worker publishes a hit to it only after the record
// has been handed to the source channel. Publishing first (update, then
// marshal, then send) let another worker's snapshot include a record that was
// still blocked on the send, and acking that other record then resumed this
// index past a record the engine never received.
func TestWorker_PositionNotPublishedBeforeSend(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Room for one record, so the worker is blocked sending the second.
	ch := make(chan opencdc.Record, 1)
	pos := NewPosition()
	w := &Worker{index: "idx", ch: ch, position: pos, batchSize: 2}

	// Built here, not in the goroutine: response fails the test on a bad
	// fixture, and only the test goroutine may do that.
	resp := response(t, "idx", 10, 20)

	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := w.handleResponse(ctx, resp); err != nil {
			t.Errorf("handleResponse: %v", err)
		}
	}()

	read := func() int64 {
		pos.mu.Lock()
		defer pos.mu.Unlock()
		return pos.IndexPositions["idx"]
	}

	// The first record is sent, so 10 is published.
	deadline := time.Now().Add(10 * time.Second)
	for read() != 10 {
		if time.Now().After(deadline) {
			t.Fatalf("index position is %d, want 10 once the first record was sent", read())
		}
		time.Sleep(time.Millisecond)
	}

	// The second record cannot be sent (the buffer is full), so 20 must not
	// appear in the shared position while that holds.
	for until := time.Now().Add(250 * time.Millisecond); time.Now().Before(until); {
		if got := read(); got != 10 {
			t.Fatalf("index position is %d while the record for 20 is unsent, want 10", got)
		}
		time.Sleep(time.Millisecond)
	}

	if got := sortID(t, <-ch); got != 10 {
		t.Fatalf("first record is for %d, want 10", got)
	}
	if got := sortID(t, <-ch); got != 20 {
		t.Fatalf("second record is for %d, want 20", got)
	}
	<-done
}

// TestWorker_PositionNeverClaimsUnsentRecord states the invariant across
// index workers: a record's position may only account for records ordered
// before it in the source channel, which is to say records the engine has
// already received and acked. Anything else is a skip on restart (invariant 3)
// because the engine persists one record's position, and with source batching
// on it persists the last position of a whole batch.
func TestWorker_PositionNeverClaimsUnsentRecord(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const perIndex = 60
	ids := make([]int64, 0, perIndex)
	for i := 1; i <= perIndex; i++ {
		ids = append(ids, int64(i))
	}

	// A small buffer, so the workers interleave and block on each other.
	ch := make(chan opencdc.Record, 4)
	pos := NewPosition()

	indexes := []string{"a", "b"}
	done := make(chan struct{}, len(indexes))
	for _, index := range indexes {
		w := &Worker{index: index, ch: ch, position: pos, batchSize: perIndex}
		resp := response(t, index, ids...) // on the test goroutine, see above
		go func() {
			defer func() { done <- struct{}{} }()
			if err := w.handleResponse(ctx, resp); err != nil {
				t.Errorf("handleResponse: %v", err)
			}
		}()
	}

	// received[index] is the highest sort ID of that index delivered so far.
	received := map[string]int64{}
	for range len(indexes) * perIndex {
		var rec opencdc.Record
		select {
		case rec = <-ch:
		case <-time.After(30 * time.Second):
			t.Fatal("timed out waiting for records")
		}

		own := rec.Metadata[opencdc.MetadataCollection]
		id := sortID(t, rec)

		var carried Position
		if err := json.Unmarshal(rec.Position, &carried); err != nil {
			t.Fatalf("unmarshal position %s: %v", rec.Position, err)
		}
		for index, claimed := range carried.IndexPositions {
			if index == own {
				if claimed != id {
					t.Fatalf("record %s/%d carries %d for its own index", own, id, claimed)
				}
				continue
			}
			if claimed > received[index] {
				t.Fatalf("record %s/%d carries %s=%d, but only %d of %s has been delivered: "+
					"acking this record would skip %s", own, id, index, claimed, received[index], index, index)
			}
		}
		received[own] = id
	}

	for range indexes {
		<-done
	}
}
