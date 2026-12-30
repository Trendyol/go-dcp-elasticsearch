package document

import (
	"errors"
	"math"
	"testing"
	"time"
	"unsafe"
)

func TestConcurrencyMemoryLayout(t *testing.T) {
	if unsafe.Sizeof(concurrencyMeta{}) != 16 {
		t.Fatalf("expected concurrencyMeta size 16, got %d", unsafe.Sizeof(concurrencyMeta{}))
	}
	if unsafe.Alignof(concurrencyMeta{}) != unsafe.Alignof(int64(0)) {
		t.Fatalf("expected concurrencyMeta alignment %d, got %d", unsafe.Alignof(int64(0)), unsafe.Alignof(concurrencyMeta{}))
	}
	if unsafe.Sizeof(uintptr(0)) == 8 {
		if got := unsafe.Sizeof(ESActionDocument{}); got != 144 {
			t.Fatalf("expected 64-bit ESActionDocument size 144, got %d", got)
		}
	}
}

func TestKeyedLiteralsAndZeroValueCompatibility(t *testing.T) {
	routing := "shard-2"
	var zero ESActionDocument
	if err := zero.ValidateConcurrency(); err != nil {
		t.Fatalf("zero ESActionDocument failed validation: %v", err)
	}
	if _, ok := zero.ExternalVersion(); ok {
		t.Fatal("zero ESActionDocument should not report ExternalVersion")
	}
	if zero.ConflictPolicy() != ConflictPolicyInherit {
		t.Fatalf("zero ESActionDocument policy = %v, want Inherit", zero.ConflictPolicy())
	}

	keyed := ESActionDocument{
		EventTime:  time.Unix(1700000000, 0),
		ClusterKey: "analytics",
		Routing:    &routing,
		Type:       Index,
		IndexName:  "products",
		Source:     []byte(`{"ok":true}`),
		ID:         []byte("42"),
	}
	if err := keyed.ValidateConcurrency(); err != nil {
		t.Fatalf("plain keyed Index literal failed validation: %v", err)
	}
	if _, ok := keyed.ExternalVersion(); ok {
		t.Fatal("plain keyed Index literal should not report ExternalVersion")
	}
	if err := keyed.WithConflictPolicy(ConflictPolicyInherit).ValidateConcurrency(); err != nil {
		t.Fatalf("explicit ConflictPolicyInherit on plain Index failed validation: %v", err)
	}
}

func TestExternalVersionAndConflictPolicyBuilders(t *testing.T) {
	idx := NewIndexActionWithIndexName("idx", []byte("1"), []byte(`{"a":1}`), nil)
	del := NewDeleteActionWithIndexName("idx", []byte("1"), nil)

	// Value receivers are copy-isolated; builders are order-independent.
	orig := idx
	first := orig.WithExternalVersion(7)
	second := first.WithConflictPolicy(ConflictPolicyIgnore)
	third := orig.WithConflictPolicy(ConflictPolicyIgnore).WithExternalVersion(7)
	if _, ok := orig.ExternalVersion(); ok || orig.ConflictPolicy() != ConflictPolicyInherit {
		t.Fatal("builder mutated original action")
	}
	for name, act := range map[string]ESActionDocument{"ext_then_policy": second, "policy_then_ext": third} {
		if err := act.ValidateConcurrency(); err != nil {
			t.Fatalf("%s unexpected validation error: %v", name, err)
		}
		if v, ok := act.ExternalVersion(); !ok || v != 7 {
			t.Fatalf("%s ExternalVersion() = (%d,%v), want (7,true)", name, v, ok)
		}
		if act.ConflictPolicy() != ConflictPolicyIgnore {
			t.Fatalf("%s conflict policy = %v, want Ignore", name, act.ConflictPolicy())
		}
	}

	// Delete supports external versioning too.
	validDel := del.WithExternalVersion(9)
	if err := validDel.ValidateConcurrency(); err != nil {
		t.Fatalf("unexpected Delete+ExternalVersion error: %v", err)
	}
	if v, ok := validDel.ExternalVersion(); !ok || v != 9 {
		t.Fatalf("Delete ExternalVersion() = (%d,%v), want (9,true)", v, ok)
	}

	// Updating the version overwrites the previous valid value.
	updated := del.WithExternalVersion(10).WithExternalVersion(11)
	if v, ok := updated.ExternalVersion(); !ok || v != 11 {
		t.Fatalf("updated ExternalVersion() = (%d,%v), want (11,true)", v, ok)
	}
}

func TestExternalGTEVersionBuilders(t *testing.T) {
	idx := NewIndexActionWithIndexName("idx", []byte("1"), []byte(`{"a":1}`), nil)

	// Value receivers are copy-isolated.
	orig := idx
	gte := orig.WithExternalGTEVersion(7)
	if _, ok := orig.ExternalVersion(); ok || orig.IsExternalGTE() {
		t.Fatal("builder mutated original action")
	}
	if err := gte.ValidateConcurrency(); err != nil {
		t.Fatalf("unexpected validation error: %v", err)
	}
	if v, ok := gte.ExternalVersion(); !ok || v != 7 {
		t.Fatalf("ExternalVersion() = (%d,%v), want (7,true)", v, ok)
	}
	if !gte.IsExternalGTE() {
		t.Fatal("gte action must report IsExternalGTE")
	}

	// A later external builder clears the GTE mode.
	backToExternal := gte.WithExternalVersion(8)
	if backToExternal.IsExternalGTE() {
		t.Fatal("WithExternalVersion must clear GTE mode")
	}
	if v, ok := backToExternal.ExternalVersion(); !ok || v != 8 {
		t.Fatalf("ExternalVersion() = (%d,%v), want (8,true)", v, ok)
	}

	// The reverse order switches GTE mode on.
	backToGTE := orig.WithExternalVersion(8).WithExternalGTEVersion(7)
	if !backToGTE.IsExternalGTE() {
		t.Fatal("last valid builder must win and report GTE mode")
	}
	if v, ok := backToGTE.ExternalVersion(); !ok || v != 7 {
		t.Fatalf("ExternalVersion() = (%d,%v), want (7,true)", v, ok)
	}

	// Delete supports GTE external versioning too.
	del := NewDeleteActionWithIndexName("idx", []byte("1"), nil).WithExternalGTEVersion(9)
	if err := del.ValidateConcurrency(); err != nil {
		t.Fatalf("unexpected Delete+GTE error: %v", err)
	}
	if v, ok := del.ExternalVersion(); !ok || v != 9 {
		t.Fatalf("Delete ExternalVersion() = (%d,%v), want (9,true)", v, ok)
	}
	if !del.IsExternalGTE() {
		t.Fatal("Delete gte action must report IsExternalGTE")
	}
}

func TestExternalGTEVersionFromCASBoundaries(t *testing.T) {
	idx := NewIndexActionWithIndexName("idx", []byte("1"), []byte(`{"a":1}`), nil)

	if v, ok := idx.WithExternalGTEVersionFromCAS(1).ExternalVersion(); !ok || v != 1 {
		t.Fatalf("cas=1 ExternalVersion() = (%d,%v), want (1,true)", v, ok)
	}
	maxCAS := idx.WithExternalGTEVersionFromCAS(uint64(math.MaxInt64))
	if v, ok := maxCAS.ExternalVersion(); !ok || v != math.MaxInt64 {
		t.Fatalf("cas=MaxInt64 ExternalVersion() = (%d,%v), want (MaxInt64,true)", v, ok)
	}
	if !maxCAS.IsExternalGTE() {
		t.Fatal("cas=MaxInt64 must report IsExternalGTE")
	}

	cases := []struct {
		name string
		act  ESActionDocument
	}{
		{"cas_zero_then_valid", idx.WithExternalGTEVersionFromCAS(0).WithExternalGTEVersion(5)},
		{"cas_overflow_then_valid", idx.WithExternalGTEVersionFromCAS(uint64(math.MaxInt64) + 1).WithExternalGTEVersion(5)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.act.ValidateConcurrency(); !errors.Is(err, ErrCASVersionOverflow) {
				t.Fatalf("ValidateConcurrency() = %v, want ErrCASVersionOverflow", err)
			}
			if _, ok := tc.act.ExternalVersion(); ok {
				t.Fatal("ExternalVersion() must return ok=false on overflow")
			}
			if tc.act.IsExternalGTE() {
				t.Fatal("overflow action must not report IsExternalGTE")
			}
		})
	}
}

func TestExternalVersionFromCASBoundaries(t *testing.T) {
	if _, err := ExternalVersionFromCAS(0); !errors.Is(err, ErrCASVersionOverflow) {
		t.Fatalf("cas=0 got %v, want ErrCASVersionOverflow", err)
	}
	if v, err := ExternalVersionFromCAS(1); err != nil || v != 1 {
		t.Fatalf("cas=1 got (%d, %v), want (1, nil)", v, err)
	}
	if v, err := ExternalVersionFromCAS(uint64(math.MaxInt64)); err != nil || v != math.MaxInt64 {
		t.Fatalf("cas=MaxInt64 got (%d, %v), want (MaxInt64, nil)", v, err)
	}
	if _, err := ExternalVersionFromCAS(uint64(math.MaxInt64) + 1); !errors.Is(err, ErrCASVersionOverflow) {
		t.Fatalf("cas=MaxInt64+1 got %v, want ErrCASVersionOverflow", err)
	}
	if _, err := ExternalVersionFromCAS(math.MaxUint64); !errors.Is(err, ErrCASVersionOverflow) {
		t.Fatalf("cas=MaxUint64 got %v, want ErrCASVersionOverflow", err)
	}

	overflowAct := NewIndexActionWithIndexName("products", []byte("doc-9"), []byte(`{"x":1}`), nil).
		WithExternalVersionFromCAS(uint64(math.MaxInt64) + 1)
	if string(overflowAct.ID) != "doc-9" || overflowAct.IndexName != "products" || string(overflowAct.Source) != `{"x":1}` {
		t.Fatalf("overflow action lost document identity: %+v", overflowAct)
	}
	if err := overflowAct.ValidateConcurrency(); !errors.Is(err, ErrCASVersionOverflow) {
		t.Fatalf("ValidateConcurrency() = %v, want ErrCASVersionOverflow", err)
	}
	if _, ok := overflowAct.ExternalVersion(); ok {
		t.Fatal("ExternalVersion() must return ok=false on overflow")
	}
}

func TestBuilderBoundsStickyErrorsAndValidation(t *testing.T) {
	idx := NewIndexActionWithIndexName("idx", []byte("1"), []byte(`{}`), nil)
	upd := NewDocUpdateActionWithIndexName([]byte("1"), []byte(`{"a":1}`), nil, "idx", "doc")
	script := NewScriptUpdateActionWithIndexName([]byte("1"), []byte(`{"source":"noop"}`), nil, "idx")

	cases := []struct {
		name string
		act  ESActionDocument
		want error
	}{
		{"zero_ext_version", idx.WithExternalVersion(0), ErrInvalidExternalVersion},
		{"neg_ext_version", idx.WithExternalVersion(-5), ErrInvalidExternalVersion},
		{"zero_gte_version", idx.WithExternalGTEVersion(0), ErrInvalidExternalVersion},
		{"neg_gte_version", idx.WithExternalGTEVersion(-5), ErrInvalidExternalVersion},
		{"cas_zero", idx.WithExternalVersionFromCAS(0), ErrCASVersionOverflow},
		{"cas_overflow", idx.WithExternalVersionFromCAS(uint64(math.MaxInt64) + 1), ErrCASVersionOverflow},
		{"gte_cas_zero", idx.WithExternalGTEVersionFromCAS(0), ErrCASVersionOverflow},
		{"gte_cas_overflow", idx.WithExternalGTEVersionFromCAS(uint64(math.MaxInt64) + 1), ErrCASVersionOverflow},
		{"ext_on_doc_update", upd.WithExternalVersion(1), ErrInvalidConcurrencyCombination},
		{"ext_on_script_update", script.WithExternalVersion(1), ErrInvalidConcurrencyCombination},
		{"gte_on_doc_update", upd.WithExternalGTEVersion(1), ErrInvalidConcurrencyCombination},
		{"gte_on_script_update", script.WithExternalGTEVersion(1), ErrInvalidConcurrencyCombination},
		{"ignore_without_external", idx.WithConflictPolicy(ConflictPolicyIgnore), ErrInvalidConflictPolicy},
		{"bogus_policy", idx.WithConflictPolicy(ConflictPolicy(255)), ErrInvalidConflictPolicy},
		{"strict_policy_plain", idx.WithConflictPolicy(ConflictPolicyStrict), nil},
		{"inherited_policy_plain", idx.WithConflictPolicy(ConflictPolicyInherit), nil},
		// First invalid builder call latches and is not overwritten by later calls.
		{"sticky_zero_ext_then_valid", idx.WithExternalVersion(0).WithExternalVersion(5), ErrInvalidExternalVersion},
		{"sticky_zero_gte_then_valid", idx.WithExternalGTEVersion(0).WithExternalGTEVersion(5), ErrInvalidExternalVersion},
		{"sticky_zero_gte_then_ext", idx.WithExternalGTEVersion(0).WithExternalVersion(5), ErrInvalidExternalVersion},
		{"sticky_overflow_then_policy", idx.WithExternalVersionFromCAS(0).WithConflictPolicy(ConflictPolicy(99)), ErrCASVersionOverflow},
		{"sticky_gte_overflow_then_ext", idx.WithExternalGTEVersionFromCAS(0).WithExternalVersion(5), ErrCASVersionOverflow},
		{"sticky_policy_then_valid", idx.WithConflictPolicy(ConflictPolicy(255)).WithExternalVersion(5), ErrInvalidConflictPolicy},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.act.ValidateConcurrency(); !errors.Is(err, tc.want) {
				t.Fatalf("ValidateConcurrency() = %v, want %v", err, tc.want)
			}
		})
	}

	// Exported Type mutations after building are caught by validation.
	mutUpdateExt := idx.WithExternalVersion(5)
	mutUpdateExt.Type = DocUpdate
	if err := mutUpdateExt.ValidateConcurrency(); !errors.Is(err, ErrInvalidConcurrencyCombination) {
		t.Fatalf("post-mutated DocUpdate with ExternalVersion got %v, want ErrInvalidConcurrencyCombination", err)
	}
	mutPlainIgnore := idx.WithConflictPolicy(ConflictPolicyIgnore)
	mutPlainIgnore.Type = Delete
	if err := mutPlainIgnore.ValidateConcurrency(); !errors.Is(err, ErrInvalidConflictPolicy) {
		t.Fatalf("post-mutated plain Delete with Ignore got %v, want ErrInvalidConflictPolicy", err)
	}
}
