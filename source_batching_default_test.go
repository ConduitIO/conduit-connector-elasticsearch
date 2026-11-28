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

package elasticsearch_test

import (
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/config"
	elasticsearch "github.com/conduitio/conduit-connector-elasticsearch"
	"github.com/matryer/is"
)

// TestSourceSpec_BatchingDefault pins what a pipeline that sets no
// sdk.batch.* gets from this source: a batch of up to 100 records with no
// collection delay, the SDK's adaptive drain (conduit-connector-sdk v0.18.0,
// design docs/design-documents/20261027-default-source-batching.md in
// ConduitIO/conduit).
//
// The source inherits the SDK default rather than pinning one of its own. Its
// records are search hits that the index workers have already materialised in
// the source channel (its own batchSize, 1000 by default), so draining up to
// 100 of them per read costs nothing and waits for nothing: the collector
// blocks for the first record and takes what is queued. A pinned window
// (a non-zero sdk.batch.delay) would instead make every incomplete batch wait
// out the timer, which for an index that gains a few documents per poll is the
// common case, and a larger size would hold more documents in the SDK's
// read-ahead for about a tenth more throughput at saturation.
//
// The runtime applies defaults from the embedded spec, not from the SDK's
// struct tags, so the spec is what has to carry them: an SDK bump that moves
// the default moves this connector's behaviour, and this test is where that
// shows up.
func TestSourceSpec_BatchingDefault(t *testing.T) {
	is := is.New(t)

	spec := elasticsearch.Connector.NewSpecification()

	size := spec.SourceParams["sdk.batch.size"]
	delay := spec.SourceParams["sdk.batch.delay"]

	is.Equal(size.Default, "100") // up to 100 records per read

	d, err := time.ParseDuration(delay.Default)
	is.NoErr(err)
	is.Equal(d, time.Duration(0)) // adaptive drain, no collection window

	// What the SDK actually applies to a config that sets neither parameter.
	applied := config.Config{}.ApplyDefaults(spec.SourceParams)
	is.Equal(applied["sdk.batch.size"], "100")
	d, err = time.ParseDuration(applied["sdk.batch.delay"])
	is.NoErr(err)
	is.Equal(d, time.Duration(0))

	// The destination's own pin (1000/1s, one bulk request per batch, the
	// replacement for the deprecated bulkSize) is not touched by the source
	// default: this PR changes the read side only.
	is.Equal(spec.DestinationParams["sdk.batch.size"].Default, "1000")
	dd, err := time.ParseDuration(spec.DestinationParams["sdk.batch.delay"].Default)
	is.NoErr(err)
	is.Equal(dd, time.Second)
}
