package main

import (
	"os"

	dcpelasticsearch "github.com/Trendyol/go-dcp-elasticsearch"
	"github.com/Trendyol/go-dcp-elasticsearch/couchbase"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/document"
	"github.com/rs/zerolog"
)

func mapper(event couchbase.Event) []document.ESActionDocument {
	if event.IsMutated {
		e := document.NewIndexAction(event.Key, event.Value, nil)
		return []document.ESActionDocument{e}
	}
	e := document.NewDeleteAction(event.Key, nil)
	return []document.ESActionDocument{e}
}

func main() {
	logger := createLogger()
	connector, err := dcpelasticsearch.NewConnectorBuilder("config.yml").
		SetMapper(mapper).
		SetLogger(logger).
		Build()
	if err != nil {
		panic(err)
	}

	defer connector.Close()
	connector.Start()
}

func createLogger() zerolog.Logger {
	zerolog.MessageFieldName = "msg"
	zerolog.LevelFieldName = "logLevel"
	zerolog.TimestampFieldName = "timestamp"

	return zerolog.New(os.Stdout).
		Level(zerolog.ErrorLevel).
		With().
		Timestamp().
		Logger()
}
