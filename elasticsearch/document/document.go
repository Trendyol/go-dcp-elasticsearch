package document

import (
	"bytes"
	"encoding/json"
	"time"

	"github.com/Trendyol/go-dcp-elasticsearch/helper"
)

type EsAction string

const (
	Index        EsAction = "Index"
	Delete       EsAction = "Delete"
	DocUpdate    EsAction = "DocUpdate"
	ScriptUpdate EsAction = "ScriptUpdate"
)

type ESActionDocument struct {
	EventTime   time.Time
	ClusterKey  string
	Routing     *string
	Type        EsAction
	IndexName   string
	Source      []byte
	ID          []byte
	concurrency concurrencyMeta
}

var utf8BOM = []byte{0xEF, 0xBB, 0xBF}

func encodeDocUpdateSource(partialIndexObjectName string, source []byte) []byte {
	trimmed := bytes.TrimSpace(bytes.TrimPrefix(source, utf8BOM))
	if len(trimmed) == 0 {
		trimmed = []byte("null")
	} else if !json.Valid(trimmed) {
		// Prevent invalid raw JSON bytes from injecting sibling fields or closing the
		// outer {"doc":...} wrapper to inject top-level _update directives; emit a
		// guaranteed-invalid JSON object so bulk's partitionValidActions (or
		// Elasticsearch for direct callers) rejects this item without mutating siblings.
		trimmed = nil
	}
	out := make([]byte, 0, len(partialIndexObjectName)+len(trimmed)+6)
	out = append(out, '{', '"')
	out = helper.AppendEscapedJSONString(out, helper.Byte(partialIndexObjectName))
	out = append(out, '"', ':')
	out = append(out, trimmed...)
	out = append(out, '}')
	return out
}

func NewDeleteAction(key []byte, routing *string) ESActionDocument {
	return ESActionDocument{
		ID:      key,
		Routing: routing,
		Type:    Delete,
	}
}

func NewDeleteActionWithIndexName(indexName string, key []byte, routing *string) ESActionDocument {
	return ESActionDocument{
		ID:        key,
		Routing:   routing,
		Type:      Delete,
		IndexName: indexName,
	}
}

func NewIndexAction(key []byte, source []byte, routing *string) ESActionDocument {
	return ESActionDocument{
		ID:      key,
		Routing: routing,
		Source:  source,
		Type:    Index,
	}
}

func NewIndexActionWithIndexName(indexName string, key []byte, source []byte, routing *string) ESActionDocument {
	return ESActionDocument{
		ID:        key,
		Routing:   routing,
		Source:    source,
		Type:      Index,
		IndexName: indexName,
	}
}

func NewDocUpdateAction(key []byte, source []byte, routing *string, partialIndexObjectName string) ESActionDocument {
	return ESActionDocument{
		ID:      key,
		Routing: routing,
		Source:  encodeDocUpdateSource(partialIndexObjectName, source),
		Type:    DocUpdate,
	}
}

func NewDocUpdateActionWithIndexName(
	key []byte,
	source []byte,
	routing *string,
	indexName string,
	partialIndexObjectName string,
) ESActionDocument {
	return ESActionDocument{
		ID:        key,
		Routing:   routing,
		Source:    encodeDocUpdateSource(partialIndexObjectName, source),
		Type:      DocUpdate,
		IndexName: indexName,
	}
}

func NewScriptUpdateAction(id []byte, script []byte, routing *string) ESActionDocument {
	return ESActionDocument{
		ID:      id,
		Type:    ScriptUpdate,
		Source:  script,
		Routing: routing,
	}
}

func NewScriptUpdateActionWithIndexName(id []byte, script []byte, routing *string, indexName string) ESActionDocument {
	return ESActionDocument{
		ID:        id,
		Type:      ScriptUpdate,
		Source:    script,
		Routing:   routing,
		IndexName: indexName,
	}
}
