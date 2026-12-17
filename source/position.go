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
	"encoding/json"
	"fmt"
	"sync"

	"github.com/conduitio/conduit-commons/opencdc"
)

// Position represents position of a document in an index.
//
// One Position is shared by every index worker, and it holds only the
// positions of records already handed to the source channel. A record's own
// position is a snapshot of it with that record's index advanced
// ([Position.snapshotWith]), so a position never claims progress for a record
// that has not been sent yet. Invariant 2 and 3: the channel is FIFO, so every
// record a snapshot accounts for is ordered before the record carrying it and
// is acked before it; the engine can therefore persist any record's position
// without skipping another index's record. See the comment in
// Worker.handleResponse.
type Position struct {
	mu             sync.Mutex
	IndexPositions map[string]int64 `json:"indexPositions"`
}

// NewPosition initializes a new position when sdk position is nil.
func NewPosition() *Position {
	return &Position{IndexPositions: make(map[string]int64)}
}

// ParseSDKPosition parses opencdc.Position and returns Position.
func ParseSDKPosition(position opencdc.Position) (*Position, error) {
	var pos Position

	if position == nil {
		return NewPosition(), nil
	}

	if err := json.Unmarshal(position, &pos); err != nil {
		return nil, fmt.Errorf("unmarshal opencdc.Position into Position: %w", err)
	}

	return &pos, nil
}

// marshal marshals Position and returns opencdc.Position or an error.
//
// This is the whole shared position, which is not what a record carries: a
// worker builds a record's position with [Position.snapshotWith] so it cannot
// claim another index's record that has not been sent. Do not use this to
// position a record.
func (p *Position) marshal() (opencdc.Position, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	positionBytes, err := json.Marshal(p)
	if err != nil {
		return nil, fmt.Errorf("marshal position: %w", err)
	}
	return positionBytes, nil
}

// update updates an index position in the source position. A worker calls it
// only after the record has been handed to the source channel, so the shared
// position never runs ahead of what was sent.
func (p *Position) update(index string, lastRecordSortID int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.IndexPositions[index] = lastRecordSortID
}

// snapshotWith marshals the position a record of index gets: the positions of
// the records already sent, with index advanced to lastRecordSortID. Taking
// the copy and setting the entry under one lock is what makes the result a
// position of this record and nothing newer; marshalling the shared position
// after updating it would let another index's concurrent update, for a record
// still waiting to be sent, into this record's position, and acking this
// record would then skip that one.
func (p *Position) snapshotWith(index string, lastRecordSortID int64) (opencdc.Position, error) {
	p.mu.Lock()
	snapshot := &Position{IndexPositions: make(map[string]int64, len(p.IndexPositions)+1)}
	for i, id := range p.IndexPositions {
		snapshot.IndexPositions[i] = id
	}
	snapshot.IndexPositions[index] = lastRecordSortID
	p.mu.Unlock()

	positionBytes, err := marshalPosition(snapshot)
	if err != nil {
		return nil, fmt.Errorf("marshal position: %w", err)
	}
	return positionBytes, nil
}

// marshalPosition encodes a record's position. A map[string]int64 always
// encodes, so the error is not expected; it is a variable so a test can make
// it fail and check that the worker stops instead of skipping the hit.
var marshalPosition = func(p *Position) ([]byte, error) { return json.Marshal(p) }
