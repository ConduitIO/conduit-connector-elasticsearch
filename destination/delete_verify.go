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
	"errors"
	"fmt"
	"net/http"
	"sort"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-elasticsearch/internal/elasticsearch/api"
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

// idsPerSearch is how many ids one verification search carries.
const idsPerSearch = 1000

// docKey is a document id in a concrete index.
type docKey struct{ index, id string }

// finalDocuments is how many unrouted documents the batch itself leaves for key
// after its last operation on it: one if that operation wrote it, none if it
// deleted it (or the batch never touched it again). The connector sends no
// routing, so all its writes of one id land on one document, whatever their
// number.
func finalDocuments(items []bulkResponseItems, key docKey) int {
	final := 0
	for _, item := range items {
		for _, w := range []*bulkResponseItem{item.Index, item.Create, item.Update} {
			if w != nil && w.Status >= 200 && w.Status < 300 && w.IndexName == key.index && w.ID == key.id {
				final = 1
			}
		}
		if del := item.Delete; del != nil && del.IndexName == key.index && del.ID == key.id &&
			((del.Status >= 200 && del.Status < 300) || del.Status == http.StatusNotFound) {
			final = 0
		}
	}
	return final
}

// verifyDeletes checks the deletes of items that answered 404 (unconfirmed,
// the positions of those items, ascending). Elasticsearch sends a delete to the
// shard its routing value picks. A document written with a routing value the
// connector does not send sits on another shard, so the delete answers 404
// "not_found" and the document stays. The check searches all shards for the
// ids, in the concrete index of the response and in the name the record was
// written to (which may be an alias over several indices, where the delete went
// to the write index only). It returns the position of the first delete whose
// id has more documents than the batch itself left, or whose check could not
// be made, with the error; records before it are confirmed. It returns (0, nil)
// if every document is gone.
//
// A search that did not return everything it matched is a failed check, not an
// empty answer.
//
// Invariant 1: a delete is acknowledged only if its document is gone.
func (d *Destination) verifyDeletes(
	ctx context.Context, records []opencdc.Record, items []bulkResponseItems, unconfirmed []int,
) (int, error) {
	if len(unconfirmed) == 0 {
		return 0, nil
	}
	failed := func(n int, err error) (int, error) {
		it := items[n].Delete
		hint := ""
		var se *api.StatusError
		if errors.As(err, &se) && se.Status == http.StatusForbidden {
			hint = ": the connection lacks a privilege (the check refreshes with the \"maintenance\" index privilege and searches " +
				"with \"read\", on the index and on the alias it writes to)"
		}
		return n, fmt.Errorf(
			"%s: the delete of key=%s in index %q answered 404 and the search that checks whether the "+
				"document is gone failed%s: %w. Nothing from this record on was acknowledged; it is retried",
			ErrorCodeDeleteVerificationFailed, it.ID, it.IndexName, hint, err,
		)
	}

	plan, err := d.searchPlanFor(records, items, unconfirmed)
	if err != nil {
		return failed(err.n, err.err)
	}
	counts, cerr := d.countAll(ctx, plan)
	if cerr != nil {
		// Invariant 1: neither acknowledged nor assumed done. Stop at the first
		// delete that needs the answer.
		return failed(unconfirmed[0], cerr)
	}
	namesOf, keys := plan.namesOf, plan.keys

	for i, n := range unconfirmed {
		it := items[n].Delete
		found := 0
		for _, name := range namesOf[i] {
			found = max(found, counts[name][it.ID])
		}
		// guard: delete-404-mismatch-found tests=^TestDestination_Write_DeleteRoutingMismatch$
		if found > finalDocuments(items, keys[i]) {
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

// searchPlan is what verifyDeletes asks Elasticsearch: the names to search, and
// for each the ids. Every name is refreshed first.
type searchPlan struct {
	targets map[string]*searchTarget
	keys    []docKey   // per unconfirmed delete
	namesOf [][]string // per unconfirmed delete: the names that can hold its document
}

type searchTarget struct {
	ids     map[string]bool
	refresh bool
}

type planError struct {
	n   int
	err error
}

func (d *Destination) searchPlanFor(records []opencdc.Record, items []bulkResponseItems, unconfirmed []int) (*searchPlan, *planError) {
	plan := &searchPlan{
		targets: map[string]*searchTarget{},
		keys:    make([]docKey, len(unconfirmed)),
		namesOf: make([][]string, len(unconfirmed)),
	}
	for i, n := range unconfirmed {
		it := items[n].Delete
		plan.keys[i] = docKey{it.IndexName, it.ID}
		written, err := d.getIndexName(records[n])
		if err != nil {
			return nil, &planError{n, fmt.Errorf("the index of the record: %w", err)}
		}
		names := []string{it.IndexName}
		if written != "" && written != it.IndexName {
			names = append(names, written)
		}
		plan.namesOf[i] = names
		for _, name := range names {
			t := plan.targets[name]
			if t == nil {
				// Invariant 1: always refresh before the search. A routed document
				// another writer indexed less than a refresh interval ago (never,
				// with refresh_interval -1) is not visible to a search, and would
				// be read as gone. The refresh needs the maintenance privilege.
				t = &searchTarget{ids: map[string]bool{}, refresh: true}
				plan.targets[name] = t
			}
			t.ids[it.ID] = true
		}
	}
	return plan, nil
}

// countAll searches every name of the plan, ids in chunks, and returns the
// documents per name and id.
func (d *Destination) countAll(ctx context.Context, plan *searchPlan) (map[string]map[string]int, error) {
	names := make([]string, 0, len(plan.targets))
	for name := range plan.targets {
		names = append(names, name)
	}
	sort.Strings(names)

	counts := map[string]map[string]int{}
	for _, name := range names {
		t := plan.targets[name]
		ids := make([]string, 0, len(t.ids))
		for id := range t.ids {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		counts[name] = map[string]int{}
		for start := 0; start < len(ids); start += idsPerSearch {
			end := min(start+idsPerSearch, len(ids))
			c, err := d.client.CountIDs(ctx, name, ids[start:end], t.refresh)
			if err != nil {
				return nil, err
			}
			for id, n := range c {
				counts[name][id] = n
			}
		}
	}
	return counts, nil
}
