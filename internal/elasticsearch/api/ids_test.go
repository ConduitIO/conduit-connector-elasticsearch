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

package api

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIDsResponse_CountHits(t *testing.T) {
	parse := func(body string) IDsResponse {
		var r IDsResponse
		require.NoError(t, json.Unmarshal([]byte(body), &r))
		return r
	}

	t.Run("counts documents per id, a number total (5 and 6)", func(t *testing.T) {
		c, err := parse(`{"hits":{"total":3,"hits":[{"_id":"a"},{"_id":"a"},{"_id":"b"}]}}`).CountHits()
		require.NoError(t, err)
		require.Equal(t, map[string]int{"a": 2, "b": 1}, c)
	})
	t.Run("an object total (7 and later)", func(t *testing.T) {
		c, err := parse(`{"hits":{"total":{"value":1,"relation":"eq"},"hits":[{"_id":"a"}]}}`).CountHits()
		require.NoError(t, err)
		require.Equal(t, map[string]int{"a": 1}, c)
	})
	t.Run("fewer hits than matches is an error, never a smaller count", func(t *testing.T) {
		_, err := parse(`{"hits":{"total":{"value":5,"relation":"eq"},"hits":[{"_id":"a"},{"_id":"b"}]}}`).CountHits()
		require.Error(t, err)
		require.Contains(t, err.Error(), "incomplete")
	})
	t.Run("a response that does not say how many matched is an error", func(t *testing.T) {
		_, err := parse(`{"hits":{"hits":[{"_id":"a"}]}}`).CountHits()
		require.Error(t, err)
	})
}

func TestCreateIDsBody(t *testing.T) {
	require.Contains(t, CreateIDsBody([]string{"a"}, true), `"track_total_hits":true`)
	require.NotContains(t, CreateIDsBody([]string{"a"}, false), "track_total_hits")
	require.Contains(t, CreateIDsBody([]string{"a"}, false), `"size":10000`)
}
