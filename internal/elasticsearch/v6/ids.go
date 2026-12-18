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

package v6

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/conduitio/conduit-connector-elasticsearch/internal/elasticsearch/api"
	"github.com/elastic/go-elasticsearch/v6/esapi"
)

// CountIDs searches every shard of the index (or alias) for the documents with
// the given ids, and returns how many documents carry each, after refreshing it
// if refresh is set. A missing index holds none. It fails if the search did
// not return everything it matched.
func (c *Client) CountIDs(ctx context.Context, index string, ids []string, refresh bool) (map[string]int, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	if refresh {
		res, err := esapi.IndicesRefreshRequest{Index: []string{index}}.Do(ctx, c.es)
		if err != nil {
			return nil, fmt.Errorf("refreshing index %q: %w", index, err)
		}
		res.Body.Close()
		switch {
		case res.StatusCode == http.StatusNotFound:
			return map[string]int{}, nil
		case res.StatusCode == http.StatusForbidden:
			return nil, &api.StatusError{Op: "refresh", Index: index, Status: res.StatusCode}
		case res.IsError():
			return nil, fmt.Errorf("refreshing index %q: %s", index, res.Status())
		}
	}

	res, err := esapi.SearchRequest{
		Index: []string{index},
		Body:  strings.NewReader(api.CreateIDsBody(ids, false)),
	}.Do(ctx, c.es)
	if err != nil {
		return nil, fmt.Errorf("searching index %q: %w", index, err)
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusNotFound {
		return map[string]int{}, nil
	}
	if res.StatusCode == http.StatusForbidden {
		return nil, &api.StatusError{Op: "search", Index: index, Status: res.StatusCode}
	}
	if res.IsError() {
		return nil, fmt.Errorf("searching index %q: %s", index, res.Status())
	}

	var response api.IDsResponse
	if err := json.NewDecoder(res.Body).Decode(&response); err != nil {
		return nil, fmt.Errorf("parsing the search response for index %q: %w", index, err)
	}
	counts, err := response.CountHits()
	if err != nil {
		return nil, fmt.Errorf("searching index %q: %w", index, err)
	}
	return counts, nil
}
