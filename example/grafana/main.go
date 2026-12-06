package main

import (
	"fmt"
	"math"
	"time"

	dcpelasticsearch "github.com/Trendyol/go-dcp-elasticsearch"
	"github.com/Trendyol/go-dcp-elasticsearch/couchbase"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/document"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/couchbase/gocb/v2"
)

func mapper(event couchbase.Event) []document.ESActionDocument {
	if event.IsMutated {
		return []document.ESActionDocument{document.NewIndexAction(event.Key, event.Value, nil)}
	}
	return []document.ESActionDocument{document.NewDeleteAction(event.Key, nil)}
}

func main() {
	go seedCouchbaseBucket()

	connector, err := dcpelasticsearch.NewConnectorBuilder("config.yml").
		SetMapper(mapper).
		Build()
	if err != nil {
		logger.Log.Error("failed to build connector", "error", err)
		panic(err)
	}

	defer connector.Close()
	connector.Start()
}

func connectBucketWithRetry() (*gocb.Cluster, *gocb.Collection) {
	for {
		cluster, err := gocb.Connect("couchbase://couchbase", gocb.ClusterOptions{
			Username: "user",
			Password: "password",
		})
		if err == nil {
			bucket := cluster.Bucket("dcp-test")
			if err = bucket.WaitUntilReady(10*time.Second, nil); err == nil {
				return cluster, bucket.DefaultCollection()
			}
			_ = cluster.Close(nil)
		}
		logger.Log.Warn("waiting for couchbase bucket before seeding", "error", err)
		time.Sleep(2 * time.Second)
	}
}

func seedCouchbaseBucket() {
	cluster, collection := connectBucketWithRetry()
	defer func() { _ = cluster.Close(nil) }()

	var (
		counter    int
		tick       int
		expiringID []string
	)
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for range ticker.C {
		tick++
		// Wave-shaped batch size (4..32 docs/tick) so rate, batch size, and latency panels show live dynamics.
		batch := 18 + int(14*math.Sin(float64(tick)/8.0))
		for range batch {
			counter++
			id := fmt.Sprintf("doc-%d", counter)
			payload := map[string]any{
				"counter": counter,
				"message": "Hello Couchbase",
				"time":    time.Now().UTC().Format(time.RFC3339Nano),
			}
			var opts *gocb.UpsertOptions
			if counter%25 == 0 {
				opts = &gocb.UpsertOptions{Expiry: 3 * time.Second}
				expiringID = append(expiringID, id)
			}
			if _, err := collection.Upsert(id, payload, opts); err != nil {
				logger.Log.Warn("error inserting document", "id", id, "error", err)
			}
		}

		// Periodically delete an earlier document and touch expired keys so deletions & expirations appear.
		if counter > 10 && tick%2 == 0 {
			delID := fmt.Sprintf("doc-%d", counter-8)
			_, _ = collection.Remove(delID, nil)
		}
		if len(expiringID) > 6 {
			oldID := expiringID[0]
			expiringID = expiringID[1:]
			_, _ = collection.Get(oldID, nil)
		}
	}
}
