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

import "encoding/json"

// CreateIDsBody creates the body of a search for the documents whose _id is in
// ids, in every shard of the index. The ids query does not route: it asks all
// shards, which is what finds a document written with a custom routing value.
func CreateIDsBody(ids []string) string {
	body, err := json.Marshal(map[string]any{
		"query":   map[string]any{"ids": map[string]any{"values": ids}},
		"size":    len(ids) * 2, // more than one document may share an _id (written with different routing)
		"_source": false,
	})
	if err != nil {
		// A string slice always marshals.
		panic(err)
	}
	return string(body)
}

// IDsResponse is the part of a search response CountIDs reads.
type IDsResponse struct {
	Hits struct {
		Hits []struct {
			ID string `json:"_id"`
		} `json:"hits"`
	} `json:"hits"`
}

// CountHits returns how many documents carry each _id of the response.
func (r IDsResponse) CountHits() map[string]int {
	counts := make(map[string]int, len(r.Hits.Hits))
	for _, h := range r.Hits.Hits {
		counts[h.ID]++
	}
	return counts
}
