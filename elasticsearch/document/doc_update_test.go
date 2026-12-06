package document

import (
	"encoding/json"
	"testing"
)

func TestNewDocUpdateAction_EscapesKeyAndEmptySource(t *testing.T) {
	keyName := "bad\"key\nwith\\slash"
	act := NewDocUpdateAction([]byte("1"), []byte(`{"x":1}`), nil, keyName)
	var decoded map[string]map[string]int
	if err := json.Unmarshal(act.Source, &decoded); err != nil {
		t.Fatalf("invalid JSON from NewDocUpdateAction: %v (%s)", err, act.Source)
	}
	if decoded[keyName]["x"] != 1 {
		t.Fatalf("unexpected decoded object: %+v", decoded)
	}

	emptyAct := NewDocUpdateActionWithIndexName([]byte("2"), nil, nil, "idx", "field")
	if string(emptyAct.Source) != `{"field":null}` {
		t.Fatalf("expected null for empty source, got %s", emptyAct.Source)
	}

	// UTF-8 BOM prefix is stripped before JSON validation.
	bomAct := NewDocUpdateAction([]byte("3"), append([]byte{0xEF, 0xBB, 0xBF}, []byte(`{"ok":true}`)...), nil, "details")
	if !json.Valid(bomAct.Source) || string(bomAct.Source) != `{"details":{"ok":true}}` {
		t.Fatalf("expected BOM stripped to valid JSON, got %s", bomAct.Source)
	}

	// Invalid raw JSON must never inject sibling document fields or close {"doc":...}.
	for _, payload := range []string{
		`1,"role":"admin","verified":true`,
		`1},"detect_noop":false,"x":{"a":1`,
		`{unclosed`,
	} {
		act := NewDocUpdateAction([]byte("inj"), []byte(payload), nil, "details")
		if json.Valid(act.Source) {
			t.Fatalf("expected invalid JSON guard for %q, got valid JSON %s", payload, act.Source)
		}
		wrapped := append(append([]byte(`{"doc":`), act.Source...), []byte(`, "doc_as_upsert":true}`)...)
		if json.Valid(wrapped) {
			t.Fatalf("wrapped _update payload unexpectedly valid for %q: %s", payload, wrapped)
		}
	}
}
