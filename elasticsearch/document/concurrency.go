package document

import (
	"errors"
	"math"
)

type ConflictPolicy uint8

const (
	ConflictPolicyInherit ConflictPolicy = iota
	ConflictPolicyStrict
	ConflictPolicyIgnore
)

var (
	ErrInvalidExternalVersion        = errors.New("document: external version must be >= 1")
	ErrCASVersionOverflow            = errors.New("document: couchbase CAS must be in [1, math.MaxInt64]")
	ErrInvalidConcurrencyCombination = errors.New("document: external versioning is only supported for Index and Delete actions")
	ErrInvalidConflictPolicy         = errors.New("document: invalid conflict policy or ConflictPolicyIgnore without external versioning")
)

const (
	invalidNone uint8 = iota
	invalidExternalVersion
	invalidCASOverflow
	invalidConflictPolicy
)

// concurrencyMeta occupies 16 bytes with zero pointers so ESActionDocument's
// metadata stays pointer-free and compact (144 B total on 64-bit).
type concurrencyMeta struct {
	externalVersion int64
	conflictPolicy  ConflictPolicy
	invalidReason   uint8
	externalGTE     bool
	_               [5]byte
}

// ExternalVersionFromCAS converts a Couchbase uint64 CAS into an Elasticsearch
// external version in [1, math.MaxInt64]. Zero is rejected because Couchbase
// CAS == 0 indicates an unset value (even though Elasticsearch itself accepts 0).
func ExternalVersionFromCAS(cas uint64) (int64, error) {
	if cas == 0 || cas > uint64(math.MaxInt64) {
		return 0, ErrCASVersionOverflow
	}
	return int64(cas), nil
}

func (a ESActionDocument) WithExternalVersion(version int64) ESActionDocument {
	return a.withExternalVersion(version, false)
}

// WithExternalGTEVersion allows an equal version to overwrite or delete the document.
func (a ESActionDocument) WithExternalGTEVersion(version int64) ESActionDocument {
	return a.withExternalVersion(version, true)
}

// withExternalVersion shares the version path for external and external_gte.
// The last valid call sets both the version and the mode bit; the first error
// latches and later calls never repair it.
func (a ESActionDocument) withExternalVersion(version int64, gte bool) ESActionDocument {
	if a.concurrency.invalidReason != invalidNone {
		return a
	}
	if version < 1 {
		a.concurrency.invalidReason = invalidExternalVersion
		return a
	}
	a.concurrency.externalVersion = version
	a.concurrency.externalGTE = gte
	return a
}

func (a ESActionDocument) WithExternalVersionFromCAS(cas uint64) ESActionDocument {
	return a.withExternalVersionFromCAS(cas, false)
}

// WithExternalGTEVersionFromCAS uses the Couchbase CAS as an inclusive version.
func (a ESActionDocument) WithExternalGTEVersionFromCAS(cas uint64) ESActionDocument {
	return a.withExternalVersionFromCAS(cas, true)
}

func (a ESActionDocument) withExternalVersionFromCAS(cas uint64, gte bool) ESActionDocument {
	if a.concurrency.invalidReason != invalidNone {
		return a
	}
	version, err := ExternalVersionFromCAS(cas)
	if err != nil {
		a.concurrency.invalidReason = invalidCASOverflow
		return a
	}
	return a.withExternalVersion(version, gte)
}

func (a ESActionDocument) WithConflictPolicy(policy ConflictPolicy) ESActionDocument {
	if a.concurrency.invalidReason != invalidNone {
		return a
	}
	if policy > ConflictPolicyIgnore {
		a.concurrency.invalidReason = invalidConflictPolicy
		return a
	}
	a.concurrency.conflictPolicy = policy
	return a
}

func (a ESActionDocument) ExternalVersion() (int64, bool) {
	if a.concurrency.externalVersion < 1 || a.ValidateConcurrency() != nil {
		return 0, false
	}
	return a.concurrency.externalVersion, true
}

// IsExternalGTE reports whether the action has a valid external_gte version.
func (a ESActionDocument) IsExternalGTE() bool {
	return a.concurrency.externalGTE && a.ValidateConcurrency() == nil
}

func (a ESActionDocument) ConflictPolicy() ConflictPolicy {
	return a.concurrency.conflictPolicy
}

func (a ESActionDocument) ValidateConcurrency() error {
	if a.concurrency.invalidReason != invalidNone {
		return invalidReasonError(a.concurrency.invalidReason)
	}
	if a.concurrency.conflictPolicy > ConflictPolicyIgnore {
		return ErrInvalidConflictPolicy
	}
	if a.concurrency.externalVersion != 0 {
		if a.concurrency.externalVersion < 1 {
			return ErrInvalidExternalVersion
		}
		switch a.Type {
		case Index, Delete:
			return nil
		default:
			return ErrInvalidConcurrencyCombination
		}
	}
	if a.concurrency.conflictPolicy == ConflictPolicyIgnore {
		return ErrInvalidConflictPolicy
	}
	return nil
}

func invalidReasonError(reason uint8) error {
	switch reason {
	case invalidExternalVersion:
		return ErrInvalidExternalVersion
	case invalidCASOverflow:
		return ErrCASVersionOverflow
	case invalidConflictPolicy:
		return ErrInvalidConflictPolicy
	default:
		return ErrInvalidConcurrencyCombination
	}
}
