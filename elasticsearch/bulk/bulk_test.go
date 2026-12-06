package bulk

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/document"
)

const (
	testIndexName    = "test-index"
	testDocID        = "123"
	testRouting      = "shard-1"
	testSimpleDoc    = `{"name":"test"}`
	testUpdatedDoc   = `{"name":"updated"}`
	updateActionMeta = `{"update":{"_index":"test-index","_id":"123"}}`
	scriptTemplate   = `{"source":"if (ctx._source.containsKey('items')) { ` +
		`ctx._source.items.add(params.item) } else { ` +
		`ctx._source.items = [params.item] }",` +
		`"lang":"painless","params":{"item":{"id":1,"name":"test"}}}`
)

func getEsActionJSON(docID []byte, action document.EsAction, indexName string, routing *string, source []byte, typeName []byte) []byte {
	return appendEsActionJSON(nil, docID, action, indexName, routing, source, typeName)
}

func Test_getEsActionJSON(t *testing.T) {
	t.Run("basic_index_actions", testBasicIndexActions)
	t.Run("routing_index_actions", testRoutingIndexActions)
	t.Run("type_index_actions", testTypeIndexActions)
	t.Run("delete_actions", testDeleteActions)
	t.Run("update_actions", testUpdateActions)
	t.Run("script_update_actions", testScriptUpdateActions)
}

func testBasicIndexActions(t *testing.T) {
	docID := []byte(testDocID)
	action := document.Index
	source := []byte(testSimpleDoc)
	var routing *string
	var typeName []byte

	actionJSON := getEsActionJSON(docID, action, testIndexName, routing, source, typeName)

	expectedAction := fmt.Sprintf(`{"index":{"_index":"%s","_id":"%s"}}`, testIndexName, testDocID) + "\n" + testSimpleDoc + "\n"
	assertJSONEqual(t, expectedAction, string(actionJSON))
}

func testRoutingIndexActions(t *testing.T) {
	docID := []byte(testDocID)
	action := document.Index
	source := []byte(testSimpleDoc)
	routing := testRouting
	var typeName []byte

	actionJSON := getEsActionJSON(docID, action, testIndexName, &routing, source, typeName)

	expectedAction := fmt.Sprintf(
		`{"index":{"_index":"%s","_id":"%s","routing":"%s"}}`,
		testIndexName,
		testDocID,
		routing,
	) + "\n" + testSimpleDoc + "\n"
	assertJSONEqual(t, expectedAction, string(actionJSON))
}

func testTypeIndexActions(t *testing.T) {
	docID := []byte(testDocID)
	action := document.Index
	source := []byte(testSimpleDoc)
	var routing *string
	typeName := []byte("_doc")

	actionJSON := getEsActionJSON(docID, action, testIndexName, routing, source, typeName)

	expectedAction := fmt.Sprintf(
		`{"index":{"_index":"%s","_id":"%s","_type":"_doc"}}`,
		testIndexName,
		testDocID,
	) + "\n" + testSimpleDoc + "\n"
	assertJSONEqual(t, expectedAction, string(actionJSON))
}

func testDeleteActions(t *testing.T) {
	t.Run("basic_delete", func(t *testing.T) {
		docID := []byte(testDocID)
		action := document.Delete
		var source []byte
		var routing *string
		var typeName []byte

		actionJSON := getEsActionJSON(docID, action, testIndexName, routing, source, typeName)

		expectedAction := fmt.Sprintf(`{"delete":{"_index":"%s","_id":"%s"}}`, testIndexName, testDocID) + "\n"
		assertJSONEqual(t, expectedAction, string(actionJSON))
	})
}

func testUpdateActions(t *testing.T) {
	t.Run("basic_update", func(t *testing.T) {
		docID := []byte(testDocID)
		action := document.DocUpdate
		source := []byte(testUpdatedDoc)
		var routing *string
		var typeName []byte

		actionJSON := getEsActionJSON(docID, action, testIndexName, routing, source, typeName)

		expectedAction := updateActionMeta + "\n" +
			fmt.Sprintf(`{"doc":%s, "doc_as_upsert":true}`, testUpdatedDoc) + "\n"
		assertJSONEqual(t, expectedAction, string(actionJSON))
	})
}

func testScriptUpdateActions(t *testing.T) {
	t.Run("basic_script_update", testBasicScriptUpdate)
}

func testBasicScriptUpdate(t *testing.T) {
	docID := []byte(testDocID)
	action := document.ScriptUpdate
	script := []byte(scriptTemplate)
	var routing *string
	var typeName []byte

	actionJSON := getEsActionJSON(docID, action, testIndexName, routing, script, typeName)

	expectedAction := fmt.Sprintf(`{"update":{"_index":"%s","_id":"%s"}}`, testIndexName, testDocID) + "\n" +
		fmt.Sprintf(`{"script":%s,"scripted_upsert":true,"upsert":{}}`, scriptTemplate) + "\n"

	assertJSONEqual(t, expectedAction, string(actionJSON))
}

func TestBulk_executeSinkResponseHandler(t *testing.T) {
	t.Run("Should_Ignore_When_Not_Sink_Response_Handler_Specified", func(t *testing.T) {
		// Given
		sut := Bulk{}

		// When
		sut.finalizeProcess(nil, nil)

		// Then
	})
	t.Run("Should_Handle_Success_And_Failure_Messages", func(t *testing.T) {
		// Given
		handler := mockSinkResponseHandler{}

		sut := Bulk{
			sinkResponseHandler: &handler,
			metric: &Metric{
				IndexingSuccessActionCounter: map[string]int64{},
				IndexingErrorActionCounter:   map[string]int64{},
			},
		}

		batchActions := []*document.ESActionDocument{
			{IndexName: "someIndex", ID: []byte("1"), Type: document.Index},
			{IndexName: "someIndex", ID: []byte("2"), Type: document.Index},
		}

		errorData := map[string]string{
			getActionKey(*batchActions[1]): "a error occurred",
		}

		// When
		sut.finalizeProcess(batchActions, errorData)
		time.Sleep(1 * time.Second)

		// Then
		sut.LockMetrics()
		defer sut.UnlockMetrics()
		if handler.successResult != "1:someIndex" {
			t.Fatalf("Success Result must be `someIndex:1` but has %s", handler.successResult)
		}
		if sut.metric.IndexingSuccessActionCounter["someIndex"] != 1 {
			t.Fatalf("Indexing success action counter must equal to 1 but has %d", sut.metric.IndexingSuccessActionCounter["someIndex"])
		}
		if handler.errorResult != "2:someIndex Error=a error occurred" {
			t.Fatalf("Success Result must be `2:someIndex Error=a error occurred` but has %s", handler.errorResult)
		}
		if sut.metric.IndexingErrorActionCounter["someIndex"] != 1 {
			t.Fatalf("Indexing error action counter must equal to 1 but has %d", sut.metric.IndexingErrorActionCounter["someIndex"])
		}
	})
}

func Test_getActionKey_clusterKey(t *testing.T) {
	a := document.ESActionDocument{
		ID:         []byte("1"),
		IndexName:  "idx",
		Type:       document.Index,
		ClusterKey: "eu",
	}
	def := document.ESActionDocument{
		ID:         []byte("eu::1"),
		IndexName:  "idx",
		Type:       document.Index,
		ClusterKey: "",
	}
	if getActionKey(a) == getActionKey(def) {
		t.Fatal("default cluster key with '::' in ID must not collide with named cluster key")
	}

	r := "r"
	ar := document.ESActionDocument{
		ID:         []byte("1"),
		IndexName:  "idx",
		Type:       document.Index,
		ClusterKey: "eu",
		Routing:    &r,
	}
	if getActionKey(a) == getActionKey(ar) {
		t.Fatal("routed and unrouted action keys must differ")
	}

	colonID := document.ESActionDocument{
		ID:        []byte("a:idx"),
		IndexName: "r1",
		Type:      document.Index,
	}
	r1 := "r1"
	colonRouting := document.ESActionDocument{
		ID:        []byte("a"),
		IndexName: "idx",
		Type:      document.Index,
		Routing:   &r1,
	}
	if getActionKey(colonID) == getActionKey(colonRouting) {
		t.Fatal("colon in ID without routing must not collide with routing key")
	}
}

func Test_fillErrorDataWithBulkRequestError(t *testing.T) {
	// Given
	batchActions := []*document.ESActionDocument{
		{IndexName: "someIndex", ID: []byte("1"), Type: document.Index},
		{IndexName: "someIndex", ID: []byte("2"), Type: document.Index},
	}

	// When
	result := fillErrorDataWithBulkRequestError(batchActions, errors.New("bulk request error, 400"))

	// Then
	k1 := getActionKey(*batchActions[0])
	k2 := getActionKey(*batchActions[1])
	if result[k1] != "bulk request error, 400" {
		t.Fatalf("result[k1] must equal `bulk request error, 400` but has %s", result[k1])
	}
	if result[k2] != "bulk request error, 400" {
		t.Fatalf("result[k2] must equal `bulk request error, 400` but has %s", result[k2])
	}
}

func Test_getActions(t *testing.T) {
	t.Run("returns_all_when_none_skipped", func(t *testing.T) {
		given := []*elasticsearch.BatchItem{
			{Action: &document.ESActionDocument{ID: []byte("1")}},
			{Action: &document.ESActionDocument{ID: []byte("2")}},
		}

		result := getActions(given)

		if len(result) != 2 {
			t.Fatalf("expected 2 items but got %d", len(result))
		}
		if string(result[0].ID) != "1" || string(result[1].ID) != "2" {
			t.Fatal("actions must be preserved in order")
		}
	})
	t.Run("skips_skipped_items", func(t *testing.T) {
		given := []*elasticsearch.BatchItem{
			{Action: &document.ESActionDocument{ID: []byte("1")}, IsSkipped: false},
			{Action: &document.ESActionDocument{ID: []byte("2")}, IsSkipped: true},
			{Action: &document.ESActionDocument{ID: []byte("3")}, IsSkipped: false},
		}

		result := getActions(given)

		if len(result) != 2 {
			t.Fatalf("expected 2 actions but got %d", len(result))
		}
		if string(result[0].ID) != "1" || string(result[1].ID) != "3" {
			t.Fatal("non-skipped actions must be preserved in order")
		}
	})
	t.Run("returns_empty_when_all_skipped", func(t *testing.T) {
		given := []*elasticsearch.BatchItem{
			{Action: &document.ESActionDocument{ID: []byte("1")}, IsSkipped: true},
			{Action: &document.ESActionDocument{ID: []byte("2")}, IsSkipped: true},
		}

		result := getActions(given)

		if len(result) != 0 {
			t.Fatalf("expected 0 actions but got %d", len(result))
		}
	})
}

func Test_getBytes(t *testing.T) {
	t.Run("returns_all_when_none_skipped", func(t *testing.T) {
		given := []*elasticsearch.BatchItem{
			{Action: &document.ESActionDocument{ID: []byte("1")}, Bytes: []byte("a")},
			{Action: &document.ESActionDocument{ID: []byte("2")}, Bytes: []byte("b")},
		}

		result := getBytes(given)

		if len(result) != 2 {
			t.Fatalf("expected 2 byte slices but got %d", len(result))
		}
	})
	t.Run("skips_skipped_items", func(t *testing.T) {
		given := []*elasticsearch.BatchItem{
			{Action: &document.ESActionDocument{ID: []byte("1")}, Bytes: []byte("a"), IsSkipped: false},
			{Action: &document.ESActionDocument{ID: []byte("2")}, Bytes: []byte("b"), IsSkipped: true},
			{Action: &document.ESActionDocument{ID: []byte("3")}, Bytes: []byte("c"), IsSkipped: false},
		}

		result := getBytes(given)

		if len(result) != 2 {
			t.Fatalf("expected 2 byte slices but got %d", len(result))
		}
		if string(result[0]) != "a" || string(result[1]) != "c" {
			t.Fatal("non-skipped bytes must be preserved in order")
		}
	})
	t.Run("returns_empty_when_all_skipped", func(t *testing.T) {
		given := []*elasticsearch.BatchItem{
			{Bytes: []byte("a"), IsSkipped: true},
			{Bytes: []byte("b"), IsSkipped: true},
		}

		result := getBytes(given)

		if len(result) != 0 {
			t.Fatalf("expected 0 byte slices but got %d", len(result))
		}
	})
}

func assertJSONEqual(t *testing.T, expected, actual string) {
	t.Helper()
	expectedParts := strings.Split(strings.TrimSpace(expected), "\n")
	actualParts := strings.Split(strings.TrimSpace(actual), "\n")

	if len(expectedParts) != len(actualParts) {
		t.Fatalf("Number of lines differ. Expected %d lines, got %d lines", len(expectedParts), len(actualParts))
	}

	for i := 0; i < len(expectedParts); i++ {
		expectedLine := strings.TrimSpace(expectedParts[i])
		actualLine := strings.TrimSpace(actualParts[i])

		if expectedLine == "" && actualLine == "" {
			continue
		}

		var expectedObj, actualObj interface{}
		if err := json.Unmarshal([]byte(expectedLine), &expectedObj); err != nil {
			t.Fatalf("Failed to parse expected JSON line %d: %v", i+1, err)
		}
		if err := json.Unmarshal([]byte(actualLine), &actualObj); err != nil {
			t.Fatalf("Failed to parse actual JSON line %d: %v", i+1, err)
		}

		if !reflect.DeepEqual(expectedObj, actualObj) {
			t.Errorf("Line %d differs.\nExpected: %s\nGot: %s", i+1, expectedLine, actualLine)
		}
	}
}

type mockSinkResponseHandler struct {
	successResult string
	errorResult   string
}

func (m *mockSinkResponseHandler) OnSuccess(ctx *elasticsearch.SinkResponseHandlerContext) {
	m.successResult = fmt.Sprintf("%s:%s", ctx.Action.ID, ctx.Action.IndexName)
}

func (m *mockSinkResponseHandler) OnError(ctx *elasticsearch.SinkResponseHandlerContext) {
	m.errorResult = fmt.Sprintf("%s:%s Error=%s", ctx.Action.ID, ctx.Action.IndexName, ctx.Err.Error())
}

func (m *mockSinkResponseHandler) OnInit(ctx *elasticsearch.SinkResponseHandlerInitContext) {}

func (m *mockSinkResponseHandler) OnBeforeBulk(_ *elasticsearch.SinkResponseHandlerBulkContext) {}

func (m *mockSinkResponseHandler) OnAfterBulk(_ *elasticsearch.SinkResponseHandlerBulkContext) {}
