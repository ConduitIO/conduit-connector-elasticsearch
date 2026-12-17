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

package destination

import (
	"context"
	"fmt"
	"net/http"
	"sort"
)

const (
	// ErrorCodeDeleteRoutingMismatch prefixes the error for a delete that
	// Elasticsearch answered with 404 while a document with that id is still in
	// the index: it was written with a routing value the delete did not send.
	ErrorCodeDeleteRoutingMismatch = "elasticsearch.destination.delete_routing_mismatch"
	// ErrorCodeDeleteVerificationFailed prefixes the error for a delete that
	// answered 404 when the search that tells a missing document from a missed
	// one failed. The delete is neither acknowledged nor assumed done.
	ErrorCodeDeleteVerificationFailed = "elasticsearch.destination.delete_verification_failed"
)

// deletedIndexIsMissing reports whether a delete's 404 says the index does not
// exist, so no document can be left in it. (A 404 for a missing document says
// result "not_found" and has no error.)
func deletedIndexIsMissing(item bulkResponseItem) bool {
	return item.Error != nil && item.Error.Type == "index_not_found_exception"
}

// writesDocument reports whether a bulk item of a write (not a delete) was
// applied.
func writesDocument(item bulkResponseItems) (bulkResponseItem, bool) {
	for _, w := range []*bulkResponseItem{item.Index, item.Create, item.Update} {
		if w != nil && w.Status >= 200 && w.Status < 300 {
			return *w, true
		}
	}
	return bulkResponseItem{}, false
}

// verifyDeletes checks the deletes of items that answered 404 (unconfirmed,
// the positions of those items, ascending). Elasticsearch sends a delete to the
// shard its routing value picks. A document written with a routing value the
// connector does not send sits on another shard, so the delete answers 404
// "not_found" and the document stays. The check refreshes each index and
// searches all its shards for the ids. It returns the position of the first
// delete whose document is still there, or whose check could not be made, with
// the error; records before it are confirmed. It returns (0, nil) if every
// document is gone.
//
// Invariant 1: a delete is acknowledged only if its document is gone.
func (d *Destination) verifyDeletes(ctx context.Context, items []bulkResponseItems, unconfirmed []int) (int, error) {
	if len(unconfirmed) == 0 {
		return 0, nil
	}

	byIndex := map[string][]string{}
	for _, n := range unconfirmed {
		it := items[n].Delete
		byIndex[it.IndexName] = append(byIndex[it.IndexName], it.ID)
	}
	indexes := make([]string, 0, len(byIndex))
	for index := range byIndex {
		indexes = append(indexes, index)
	}
	sort.Strings(indexes)

	counts := make(map[string]map[string]int, len(indexes))
	for _, index := range indexes {
		c, err := d.client.CountIDs(ctx, index, byIndex[index])
		if err != nil {
			// Invariant 1: neither acknowledged nor assumed done. Stop at the
			// first delete that needs the answer.
			return unconfirmed[0], fmt.Errorf(
				"%s: the delete of key=%s in index %q answered 404 and the search that checks whether the "+
					"document is gone failed: %w. Nothing from this record on was acknowledged; it is retried",
				ErrorCodeDeleteVerificationFailed, items[unconfirmed[0]].Delete.ID, items[unconfirmed[0]].Delete.IndexName, err,
			)
		}
		counts[index] = c
	}

	for _, n := range unconfirmed {
		it := items[n].Delete
		// A document the same batch wrote again after this delete is expected.
		expected := 0
		for _, later := range items[n+1:] {
			if w, ok := writesDocument(later); ok && w.IndexName == it.IndexName && w.ID == it.ID {
				expected++
			}
		}
		if counts[it.IndexName][it.ID] > expected {
			return n, fmt.Errorf(
				"%s: the delete of key=%s in index %q answered %d %s, but a document with that id is still in the "+
					"index: it was written with a routing value, and a delete without it goes to another shard. "+
					"The record was not acknowledged. Fix: delete the document with its routing "+
					"(DELETE /%s/_doc/%s?routing=<value>), or reindex without custom routing, then restart the pipeline. "+
					"The connector sends no routing value",
				ErrorCodeDeleteRoutingMismatch, it.ID, it.IndexName, http.StatusNotFound, resultOrNotFound(it.Result), it.IndexName, it.ID,
			)
		}
	}
	return 0, nil
}

func resultOrNotFound(r string) string {
	if r == "" {
		return "not_found"
	}
	return r
}
