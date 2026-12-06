package couchbase

import (
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/client"
)

func TestEventConstructors(t *testing.T) {
	es := &client.Client{}
	now := time.Unix(1700000000, 123).UTC()

	mut := NewMutateEvent(es, []byte("k1"), []byte(`{"a":1}`), "orders", 11, now, 3, 100, 2)
	if !mut.IsMutated || mut.IsDeleted || mut.IsExpired {
		t.Fatalf("unexpected mutate flags: %+v", mut)
	}
	if mut.ElasticsearchClient != es || string(mut.Key) != "k1" || string(mut.Value) != `{"a":1}` ||
		mut.CollectionName != "orders" || mut.Cas != 11 || !mut.EventTime.Equal(now) ||
		mut.VbID != 3 || mut.SeqNo != 100 || mut.RevNo != 2 {
		t.Fatalf("unexpected mutate fields: %+v", mut)
	}

	del := NewDeleteEvent(es, []byte("k2"), nil, "_default", 22, now, 4, 200, 5)
	if !del.IsDeleted || del.IsMutated || del.IsExpired || string(del.Key) != "k2" || del.SeqNo != 200 {
		t.Fatalf("unexpected delete event: %+v", del)
	}

	exp := NewExpireEvent(es, []byte("k3"), nil, "_default", 33, now, 5, 300, 6)
	if !exp.IsExpired || exp.IsMutated || exp.IsDeleted || string(exp.Key) != "k3" || exp.RevNo != 6 {
		t.Fatalf("unexpected expire event: %+v", exp)
	}
}
