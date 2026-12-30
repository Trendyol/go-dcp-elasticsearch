package document

import "testing"

var (
	benchActionSink ESActionDocument
	benchSliceSink  []ESActionDocument
)

func BenchmarkActionBaseline_NewIndexAction(b *testing.B) {
	key := []byte("doc-42")
	src := []byte(`{"name":"Phone","price":100}`)
	routing := "shard-1"

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		benchActionSink = NewIndexActionWithIndexName("products", key, src, &routing)
	}
}

func BenchmarkActionBaseline_SliceCopy1000(b *testing.B) {
	const batchSize = 1000
	key := []byte("doc-42")
	src := []byte(`{"name":"Phone","price":100}`)
	srcSlice := make([]ESActionDocument, batchSize)
	dstSlice := make([]ESActionDocument, batchSize)
	for i := range srcSlice {
		srcSlice[i] = NewIndexActionWithIndexName("products", key, src, nil)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		copy(dstSlice, srcSlice)
	}
	benchSliceSink = dstSlice
}

func BenchmarkActionChain_WithExternalVersionFromCAS(b *testing.B) {
	key := []byte("doc-42")
	src := []byte(`{"name":"Phone","price":100}`)
	const cas uint64 = 1720000000000000000

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		benchActionSink = NewIndexActionWithIndexName("products", key, src, nil).
			WithExternalVersionFromCAS(cas).
			WithConflictPolicy(ConflictPolicyIgnore)
	}
}

func BenchmarkActionChain_WithExternalGTEVersionFromCAS(b *testing.B) {
	key := []byte("doc-42")
	src := []byte(`{"name":"Phone","price":100}`)
	const cas uint64 = 1720000000000000000

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		benchActionSink = NewIndexActionWithIndexName("products", key, src, nil).
			WithExternalGTEVersionFromCAS(cas).
			WithConflictPolicy(ConflictPolicyIgnore)
	}
}

func BenchmarkAction_ValidateExternalVersion(b *testing.B) {
	act := NewIndexActionWithIndexName("products", []byte("doc-42"), []byte(`{"ok":true}`), nil).
		WithExternalVersionFromCAS(1720000000000000000).
		WithConflictPolicy(ConflictPolicyIgnore)

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := act.ValidateConcurrency(); err != nil {
			b.Fatal(err)
		}
	}
}
