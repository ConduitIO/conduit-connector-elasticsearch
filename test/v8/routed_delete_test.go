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

package v8

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-elasticsearch/destination"
	"github.com/conduitio/conduit-connector-elasticsearch/internal/elasticsearch"
	v8 "github.com/conduitio/conduit-connector-elasticsearch/internal/elasticsearch/v8"
	"github.com/conduitio/conduit-connector-elasticsearch/test"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/stretchr/testify/require"
)

// TestWrite_RoutedDeleteIsNotAcknowledged is the end-to-end regression test
// for #169. A document written with a routing value is deleted by an id the
// connector sends without it: Elasticsearch asks one shard, answers 404
// not_found, and the document stays. That 404 used to be acknowledged. Now the
// destination searches every shard for the id and refuses to acknowledge a
// delete whose document is still there, naming it. A delete of a document that
// does not exist is still a success (#154).
func TestWrite_RoutedDeleteIsNotAcknowledged(t *testing.T) {
	ctx := context.Background()
	const index = "routed_delete"

	cfgRaw := map[string]string{
		test.ParamVersion: elasticsearch.Version8,
		test.ParamHost:    test.Host(),
		test.ParamIndex:   index,
		test.ParamType:    "doc",
	}

	dest := destination.NewDestination()
	require.NoError(t, test.ConfigureDestination(ctx, dest, cfgRaw))
	require.NoError(t, dest.Open(ctx))
	t.Cleanup(func() { require.NoError(t, dest.Teardown(ctx)) })

	client, err := test.GetClient(cfgRaw)
	require.NoError(t, err)
	esClient := client.(*v8.Client).GetClient()

	assertIndexIsDeleted(esClient, index)
	t.Cleanup(func() { assertIndexIsDeleted(esClient, index) })

	// Five shards, and documents written with a routing value, as another
	// writer (or a routed alias) would.
	res, err := esClient.Indices.Create(index, esClient.Indices.Create.WithBody(strings.NewReader(
		`{"settings":{"number_of_shards":5,"number_of_replicas":0}}`)))
	require.NoError(t, err)
	require.False(t, res.IsError(), res.String())

	const routing = "tenantX"
	ids := []string{"a1", "a2", "a3", "a4", "a5", "a6", "a7", "a8"}
	for _, id := range ids {
		r, err := esClient.Index(index, strings.NewReader(`{"v":1}`),
			esClient.Index.WithDocumentID(id), esClient.Index.WithRouting(routing), esClient.Index.WithRefresh("true"))
		require.NoError(t, err)
		require.False(t, r.IsError(), r.String())
	}

	// A lookup without the routing value asks the shard the delete will ask: the
	// ids it does not find are the ones a delete would miss.
	var hit, missed string
	for _, id := range ids {
		r, err := esClient.Exists(index, id)
		require.NoError(t, err)
		if r.StatusCode == http.StatusOK && hit == "" {
			hit = id
		}
		if r.StatusCode == http.StatusNotFound && missed == "" {
			missed = id
		}
	}
	require.NotEmpty(t, hit, "no id of the set lands on the shard a routing-less lookup asks")
	require.NotEmpty(t, missed, "no id of the set lands on another shard than a routing-less lookup asks")

	existsRouted := func(id string) bool {
		r, err := esClient.Exists(index, id, esClient.Exists.WithRouting(routing))
		require.NoError(t, err)

		return r.StatusCode == http.StatusOK
	}
	del := func(id string) opencdc.Record {
		return sdk.SourceUtil{}.NewRecordDelete(opencdc.Position(id), nil, opencdc.RawData(id), nil)
	}

	n, err := dest.Write(ctx, []opencdc.Record{del(hit), del(missed), del("no-such-document")})
	require.Error(t, err)
	require.Contains(t, err.Error(), destination.ErrorCodeDeleteRoutingMismatch)
	require.Contains(t, err.Error(), "key="+missed+" ")
	require.Contains(t, err.Error(), `index "`+index+`"`)
	require.Equal(t, 1, n, "only the delete before the missed one is confirmed")
	require.False(t, existsRouted(hit), "the delete that found its document removed it")
	require.True(t, existsRouted(missed), "the routed document is still there, and its delete is not acknowledged")

	// Rewriting the id twice after the delete leaves one unrouted document, not
	// two: the routed copy next to it is still found (review of #199).
	upsert := func(id string) opencdc.Record {
		return sdk.SourceUtil{}.NewRecordUpdate(opencdc.Position(id), nil, opencdc.RawData(id), nil, opencdc.StructuredData{"v": 2})
	}
	n, err = dest.Write(ctx, []opencdc.Record{del(missed), upsert(missed), upsert(missed)})
	require.Error(t, err)
	require.Contains(t, err.Error(), destination.ErrorCodeDeleteRoutingMismatch)
	require.Equal(t, 0, n)
	require.True(t, existsRouted(missed), "the routed document is still there")

	// Deleting a document that is not there is still a success (#154).
	n, err = dest.Write(ctx, []opencdc.Record{del("no-such-document"), del("another-missing-one")})
	require.NoError(t, err)
	require.Equal(t, 2, n)
}

// TestWrite_DeleteThroughAliasFindsOtherBackingIndex: a delete sent to an alias
// goes to its write index only. A document with that id in another backing
// index answers 404 there, and the search of the alias finds it, so the delete
// is not acknowledged (review of #199).
func TestWrite_DeleteThroughAliasFindsOtherBackingIndex(t *testing.T) {
	ctx := context.Background()
	const (
		alias = "routed_delete_alias"
		old   = "routed_delete_old"
		now   = "routed_delete_new"
	)

	cfgRaw := map[string]string{
		test.ParamVersion: elasticsearch.Version8,
		test.ParamHost:    test.Host(),
		test.ParamIndex:   alias,
		test.ParamType:    "doc",
	}
	dest := destination.NewDestination()
	require.NoError(t, test.ConfigureDestination(ctx, dest, cfgRaw))
	require.NoError(t, dest.Open(ctx))
	t.Cleanup(func() { require.NoError(t, dest.Teardown(ctx)) })

	client, err := test.GetClient(cfgRaw)
	require.NoError(t, err)
	esClient := client.(*v8.Client).GetClient()

	for _, index := range []string{old, now} {
		assertIndexIsDeleted(esClient, index)
		t.Cleanup(func() { assertIndexIsDeleted(esClient, index) })
		res, err := esClient.Indices.Create(index)
		require.NoError(t, err)
		require.False(t, res.IsError(), res.String())
	}
	res, err := esClient.Indices.UpdateAliases(strings.NewReader(`{"actions":[
		{"add":{"index":"` + old + `","alias":"` + alias + `"}},
		{"add":{"index":"` + now + `","alias":"` + alias + `","is_write_index":true}}]}`))
	require.NoError(t, err)
	require.False(t, res.IsError(), res.String())

	// A document that was written before the rollover.
	r, err := esClient.Index(old, strings.NewReader(`{"v":1}`), esClient.Index.WithDocumentID("left-behind"), esClient.Index.WithRefresh("true"))
	require.NoError(t, err)
	require.False(t, r.IsError(), r.String())

	del := sdk.SourceUtil{}.NewRecordDelete(opencdc.Position("p"), nil, opencdc.RawData("left-behind"), nil)
	n, err := dest.Write(ctx, []opencdc.Record{del})
	require.Error(t, err)
	require.Contains(t, err.Error(), destination.ErrorCodeDeleteRoutingMismatch)
	require.Equal(t, 0, n)

	// A document that is in no backing index is still a success.
	gone := sdk.SourceUtil{}.NewRecordDelete(opencdc.Position("p2"), nil, opencdc.RawData("never-existed"), nil)
	n, err = dest.Write(ctx, []opencdc.Record{gone})
	require.NoError(t, err)
	require.Equal(t, 1, n)
}

// TestWrite_RoutedDeleteInIndexThatNeverRefreshes: a routed document another
// client wrote to an index with refresh_interval -1 is not visible to a search
// until someone refreshes. The delete's 404 must still be refused, because the
// destination refreshes before it searches (security review of #199).
func TestWrite_RoutedDeleteInIndexThatNeverRefreshes(t *testing.T) {
	ctx := context.Background()
	const index = "routed_delete_no_refresh"

	cfgRaw := map[string]string{
		test.ParamVersion: elasticsearch.Version8,
		test.ParamHost:    test.Host(),
		test.ParamIndex:   index,
		test.ParamType:    "doc",
	}
	dest := destination.NewDestination()
	require.NoError(t, test.ConfigureDestination(ctx, dest, cfgRaw))
	require.NoError(t, dest.Open(ctx))
	t.Cleanup(func() { require.NoError(t, dest.Teardown(ctx)) })

	client, err := test.GetClient(cfgRaw)
	require.NoError(t, err)
	esClient := client.(*v8.Client).GetClient()

	assertIndexIsDeleted(esClient, index)
	t.Cleanup(func() { assertIndexIsDeleted(esClient, index) })
	res, err := esClient.Indices.Create(index, esClient.Indices.Create.WithBody(strings.NewReader(
		`{"settings":{"number_of_shards":5,"number_of_replicas":0,"refresh_interval":"-1"}}`)))
	require.NoError(t, err)
	require.False(t, res.IsError(), res.String())

	// Written by another client, with routing, and not refreshed. Pick an id the
	// delete will miss: a lookup without routing is realtime and asks the same
	// shard the delete asks.
	var missed string
	for i := 0; i < 20 && missed == ""; i++ {
		id := "late" + string(rune('a'+i))
		r, err := esClient.Index(index, strings.NewReader(`{"v":1}`),
			esClient.Index.WithDocumentID(id), esClient.Index.WithRouting("tenantX"))
		require.NoError(t, err)
		require.False(t, r.IsError(), r.String())
		g, err := esClient.Exists(index, id)
		require.NoError(t, err)
		if g.StatusCode == http.StatusNotFound {
			missed = id
		}
	}
	require.NotEmpty(t, missed)

	// Without the refresh the search finds nothing: this is what a check that did not
	// refresh would have read as "gone".
	c, err := esClient.Count(esClient.Count.WithIndex(index))
	require.NoError(t, err)
	var counted struct {
		Count int `json:"count"`
	}
	require.NoError(t, json.NewDecoder(c.Body).Decode(&counted))
	require.Equal(t, 0, counted.Count, "the index has not refreshed: its documents are not searchable yet")

	del := sdk.SourceUtil{}.NewRecordDelete(opencdc.Position("p"), nil, opencdc.RawData(missed), nil)
	n, err := dest.Write(ctx, []opencdc.Record{del})
	require.Error(t, err)
	require.Contains(t, err.Error(), destination.ErrorCodeDeleteRoutingMismatch)
	require.Equal(t, 0, n)
}
