package document

import "testing"

func TestActionConstructors(t *testing.T) {
	routing := "r1"

	idx := NewIndexAction([]byte("1"), []byte(`{"a":1}`), &routing)
	if idx.Type != Index || string(idx.ID) != "1" || string(idx.Source) != `{"a":1}` || idx.Routing != &routing || idx.IndexName != "" {
		t.Fatalf("unexpected NewIndexAction: %+v", idx)
	}

	idxNamed := NewIndexActionWithIndexName("custom", []byte("2"), []byte(`{"a":2}`), nil)
	if idxNamed.Type != Index || idxNamed.IndexName != "custom" || string(idxNamed.ID) != "2" {
		t.Fatalf("unexpected NewIndexActionWithIndexName: %+v", idxNamed)
	}

	del := NewDeleteAction([]byte("3"), &routing)
	if del.Type != Delete || string(del.ID) != "3" || del.Routing != &routing || del.IndexName != "" {
		t.Fatalf("unexpected NewDeleteAction: %+v", del)
	}

	delNamed := NewDeleteActionWithIndexName("custom", []byte("4"), nil)
	if delNamed.Type != Delete || delNamed.IndexName != "custom" || string(delNamed.ID) != "4" {
		t.Fatalf("unexpected NewDeleteActionWithIndexName: %+v", delNamed)
	}

	upd := NewDocUpdateAction([]byte("5"), []byte(`{"x":1}`), &routing, "nested")
	if upd.Type != DocUpdate || string(upd.Source) != `{"nested":{"x":1}}` || upd.Routing != &routing {
		t.Fatalf("unexpected NewDocUpdateAction: %+v", upd)
	}

	updNamed := NewDocUpdateActionWithIndexName([]byte("6"), []byte(`42`), nil, "idx-u", "count")
	if updNamed.Type != DocUpdate || updNamed.IndexName != "idx-u" || string(updNamed.Source) != `{"count":42}` {
		t.Fatalf("unexpected NewDocUpdateActionWithIndexName: %+v", updNamed)
	}

	script := NewScriptUpdateAction([]byte("7"), []byte(`{"source":"ctx._source.n++"}`), &routing)
	if script.Type != ScriptUpdate || string(script.ID) != "7" || script.Routing != &routing {
		t.Fatalf("unexpected NewScriptUpdateAction: %+v", script)
	}

	scriptNamed := NewScriptUpdateActionWithIndexName([]byte("8"), []byte(`{"source":"noop"}`), nil, "idx-s")
	if scriptNamed.Type != ScriptUpdate || scriptNamed.IndexName != "idx-s" || string(scriptNamed.ID) != "8" {
		t.Fatalf("unexpected NewScriptUpdateActionWithIndexName: %+v", scriptNamed)
	}
}
