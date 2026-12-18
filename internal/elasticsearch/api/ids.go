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

package api

import (
	"encoding/json"
	"fmt"
)

// MaxIDsHits is the most hits one ids search asks for: the default
// index.max_result_window of Elasticsearch. A search that matches more is not
// answered in full, and CountIDs fails instead of reading it as "gone".
const MaxIDsHits = 10000

// CreateIDsBody creates the body of a search for the documents whose _id is in
// ids, in every shard of the index. The ids query does not route: it asks all
// shards, which is what finds a document written with a custom routing value.
// trackTotal asks for the exact number of matches (Elasticsearch 7 and later
// stop counting at 10000 otherwise); 5 and 6 always count exactly and do not
// know the setting.
func CreateIDsBody(ids []string, trackTotal bool) string {
	body := map[string]any{
		"query":   map[string]any{"ids": map[string]any{"values": ids}},
		"size":    MaxIDsHits,
		"_source": false,
	}
	if trackTotal {
		body["track_total_hits"] = true
	}
	b, err := json.Marshal(body)
	if err != nil {
		// A string slice always marshals.
		panic(err)
	}
	return string(b)
}

// IDsResponse is the part of a search response CountIDs reads.
type IDsResponse struct {
	Hits struct {
		// Total is a number before Elasticsearch 7 and {"value":n,"relation":"eq"} after.
		Total json.RawMessage `json:"total"`
		Hits  []struct {
			ID string `json:"_id"`
		} `json:"hits"`
	} `json:"hits"`
}

// CountHits returns how many documents carry each _id of the response. It
// fails if the response holds fewer hits than the search matched, or does not
// say how many it matched: a document that was cut off would be read as gone.
func (r IDsResponse) CountHits() (map[string]int, error) {
	var total int
	var asObject struct {
		Value int `json:"value"`
	}
	if err := json.Unmarshal(r.Hits.Total, &total); err != nil {
		if err := json.Unmarshal(r.Hits.Total, &asObject); err != nil || len(r.Hits.Total) == 0 {
			return nil, fmt.Errorf("the search response does not say how many documents matched")
		}
		total = asObject.Value
	}
	if total > len(r.Hits.Hits) {
		return nil, fmt.Errorf("the search matched %d documents and returned %d: the answer is incomplete", total, len(r.Hits.Hits))
	}
	counts := make(map[string]int, len(r.Hits.Hits))
	for _, h := range r.Hits.Hits {
		counts[h.ID]++
	}
	return counts, nil
}

// StatusError is a refresh or search that Elasticsearch refused with an HTTP
// status, 403 when the connection lacks the privilege.
type StatusError struct {
	// Op is "refresh" or "search".
	Op     string
	Index  string
	Status int
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("%s of %q answered %d", e.Op, e.Index, e.Status)
}
