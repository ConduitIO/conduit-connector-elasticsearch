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

package v7

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/conduitio/conduit-connector-elasticsearch/internal/elasticsearch"
	"github.com/conduitio/conduit-connector-elasticsearch/test"
	"github.com/stretchr/testify/require"
)

// TestClient_CountIDs: the search that backs the check of a delete that answered 404
// (#169) finds a document written with routing in every shard, counts each id, and
// finds nothing in a missing index.
func TestClient_CountIDs(t *testing.T) {
	cfg := map[string]string{test.ParamVersion: elasticsearch.Version7, test.ParamHost: test.Host(), test.ParamIndex: "zzc", test.ParamType: "doc"}
	c, err := test.GetClient(cfg)
	require.NoError(t, err)
	do := func(method, path, body string) {
		req, _ := http.NewRequestWithContext(context.Background(), method, test.Host()+path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		r, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		r.Body.Close()
		if method != "DELETE" {
			require.Less(t, r.StatusCode, 300, path)
		}
	}
	do("DELETE", "/zzc", "")
	do("PUT", "/zzc", `{"settings":{"number_of_shards":5,"number_of_replicas":0}}`)
	for _, id := range []string{"a", "b", "c", "d"} {
		do("PUT", "/zzc/doc/"+id+"?routing=tenantX", `{"v":1}`)
	}
	got, err := c.CountIDs(context.Background(), "zzc", []string{"a", "b", "zzz"}, true)
	require.NoError(t, err)
	require.Equal(t, map[string]int{"a": 1, "b": 1}, got)
	got, err = c.CountIDs(context.Background(), "no-such-index", []string{"a"}, true)
	require.NoError(t, err)
	require.Empty(t, got)
}
