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
}
