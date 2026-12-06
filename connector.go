package dcpelasticsearch

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	jsoniter "github.com/json-iterator/go"

	dcpConfig "github.com/Trendyol/go-dcp/config"
	dcpCouchbase "github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/tracing"

	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/client"

	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/document"

	"github.com/Trendyol/go-dcp/logger"

	"github.com/Trendyol/go-dcp-elasticsearch/config"
	"github.com/Trendyol/go-dcp-elasticsearch/couchbase"
	dcpElasticsearch "github.com/Trendyol/go-dcp-elasticsearch/elasticsearch"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/bulk"
	"github.com/Trendyol/go-dcp-elasticsearch/metric"
	"gopkg.in/yaml.v3"

	"github.com/Trendyol/go-dcp"
	"github.com/Trendyol/go-dcp/models"
)

const defaultConnectorShutdownDrainTimeout = 15 * time.Second

var envVarPattern = regexp.MustCompile(`\$\{([^}]+)\}`)

type Connector interface {
	Start()
	Close()
	GetDcpClient() dcpCouchbase.Client
}

var defaultNoopListenerTrace tracing.ListenerTrace = (&tracing.TracerComponent{}).
	NewListenerTracerComponent(tracing.RequestSpanContext{}).
	InitializeListenerTrace("Listen", nil)

type connector struct {
	dcp                  dcp.Dcp
	mapper               Mapper
	batchMapper          BatchMapper
	config               *config.Config
	bulk                 *bulk.Bulk
	esClient             *client.Client
	esClients            map[string]*client.Client
	sinkResponseHandler  dcpElasticsearch.SinkResponseHandler
	tracerComponent      atomic.Pointer[tracing.TracerComponent]
	stateMu              sync.Mutex
	commitStopCh         chan struct{}
	commitDoneCh         chan struct{}
	shutdownDrainTimeout time.Duration
	closeOnce            sync.Once
	started              bool
	closing              bool
}

func (c *connector) runCommitLoopWhenReady(stopCh, doneCh chan struct{}) {
	defer close(doneCh)
	if readyCh := c.dcp.WaitUntilReady(); readyCh != nil {
		select {
		case <-readyCh:
		case <-stopCh:
			return
		}
	}
	c.stateMu.Lock()
	isClosing := c.closing
	c.stateMu.Unlock()
	if isClosing {
		return
	}
	c.bulk.StartCommitLoop()
}

func (c *connector) Start() {
	if c == nil || c.dcp == nil {
		return
	}
	c.stateMu.Lock()
	if c.started || c.closing {
		c.stateMu.Unlock()
		return
	}
	c.started = true
	stopCh := make(chan struct{})
	c.commitStopCh = stopCh
	var doneCh chan struct{}
	if c.config != nil && c.bulk != nil &&
		c.config.Elasticsearch.BatchCommitTickerDuration != nil &&
		*c.config.Elasticsearch.BatchCommitTickerDuration > 0 {
		doneCh = make(chan struct{})
		c.commitDoneCh = doneCh
	}
	c.stateMu.Unlock()

	if doneCh != nil {
		go c.runCommitLoopWhenReady(stopCh, doneCh)
	}

	c.tracerComponent.Store(tracing.NewTracerComponent())
	defer func() {
		c.stopCommitWaiter()
		if c.bulk != nil {
			c.bulk.Close()
		}
		if doneCh != nil {
			<-doneCh
		}
	}()
	c.dcp.Start()
}

func (c *connector) stopCommitWaiter() {
	c.stateMu.Lock()
	c.closing = true
	if c.commitStopCh != nil {
		select {
		case <-c.commitStopCh:
		default:
			close(c.commitStopCh)
		}
	}
	c.stateMu.Unlock()
}

func (c *connector) Close() {
	if c == nil {
		return
	}
	c.closeOnce.Do(func() {
		c.stopCommitWaiter()

		drainTimeout := c.shutdownDrainTimeout
		if drainTimeout <= 0 {
			drainTimeout = defaultConnectorShutdownDrainTimeout
		}
		// Bound shutdown even when Elasticsearch is unreachable and MaxRetries is math.MaxInt.
		drainTimer := time.AfterFunc(drainTimeout, func() {
			if c.bulk != nil {
				c.bulk.Cancel()
			}
			closeElasticsearchClients(c.esClients)
		})
		if c.dcp != nil {
			c.dcp.Close()
		}
		drainTimer.Stop()

		if c.bulk != nil {
			c.bulk.Close()
		}

		c.stateMu.Lock()
		doneCh := c.commitDoneCh
		c.stateMu.Unlock()
		if doneCh != nil {
			<-doneCh
		}

		closeElasticsearchClients(c.esClients)
	})
}

func (c *connector) GetDcpClient() dcpCouchbase.Client {
	if c == nil || c.dcp == nil {
		return nil
	}
	return c.dcp.GetClient()
}

func (c *connector) startListenerTrace() (tracing.ListenerTrace, bool) {
	tc := c.tracerComponent.Load()
	if tc == nil || tc.IsNoop() {
		return defaultNoopListenerTrace, false
	}
	ltc := tc.NewListenerTracerComponent(tracing.RequestSpanContext{})
	return ltc.InitializeListenerTrace("Listen", nil), true
}

func (c *connector) mapBatchItem(item *models.BatchItem) (time.Time, string, []document.ESActionDocument) {
	var e couchbase.Event
	switch item.Kind {
	case models.BatchEventMutation:
		e = couchbase.NewMutateEvent(
			c.esClient,
			item.Key, item.Value,
			item.CollectionName, item.Cas, item.EventTime, item.VbID, item.Offset.SeqNo, item.RevNo,
		)
	case models.BatchEventExpiration:
		e = couchbase.NewExpireEvent(
			c.esClient,
			item.Key, nil,
			item.CollectionName, item.Cas, item.EventTime, item.VbID, item.Offset.SeqNo, item.RevNo,
		)
	case models.BatchEventDeletion:
		e = couchbase.NewDeleteEvent(
			c.esClient,
			item.Key, item.Value,
			item.CollectionName, item.Cas, item.EventTime, item.VbID, item.Offset.SeqNo, item.RevNo,
		)
	default:
		logger.Log.Warn("skipping unknown DCP batch event kind", "kind", item.Kind)
		return time.Time{}, "", nil
	}
	e.ScopeName = item.ScopeName

	listenerTrace, shouldFinish := c.startListenerTrace()
	if shouldFinish {
		defer listenerTrace.Finish()
	}
	e.ListenerTrace = listenerTrace

	return item.EventTime, item.CollectionName, c.mapper(e)
}

func (c *connector) handleBatch(batch *models.Batch) error {
	if batch == nil || len(batch.Items) == 0 {
		return nil
	}
	origItems := batch.Items
	if c.batchMapper != nil {
		listenerTrace, shouldFinish := c.startListenerTrace()
		if shouldFinish {
			defer listenerTrace.Finish()
		}
		mapped := c.batchMapper(batch)
		if len(mapped) > len(origItems) {
			logger.Log.Warn(
				"batch mapper returned more entries than batch items; ignoring trailing entries",
				"mapped", len(mapped),
				"items", len(origItems),
			)
		}
		c.bulk.ProcessBatch(
			len(origItems),
			func(i int) (time.Time, string, []document.ESActionDocument) {
				item := &origItems[i]
				if i >= len(mapped) {
					return item.EventTime, item.CollectionName, nil
				}
				return item.EventTime, item.CollectionName, mapped[i]
			},
			batch.Ack,
			batch.Commit,
		)
		return nil
	}
	c.bulk.ProcessBatch(
		len(origItems),
		func(i int) (time.Time, string, []document.ESActionDocument) {
			return c.mapBatchItem(&origItems[i])
		},
		batch.Ack,
		batch.Commit,
	)
	return nil
}

func isYAMLNullLiteral(s string) bool {
	switch s {
	case "~", "null", "Null", "NULL":
		return true
	default:
		return false
	}
}

func expandEnvInYAMLNode(node *yaml.Node) {
	if node == nil {
		return
	}
	if node.Kind == yaml.ScalarNode {
		replaced := false
		expanded := envVarPattern.ReplaceAllStringFunc(node.Value, func(match string) string {
			sub := envVarPattern.FindStringSubmatch(match)
			if len(sub) == 2 {
				if val, exists := os.LookupEnv(sub[1]); exists {
					replaced = true
					return val
				}
			}
			return match
		})
		if replaced {
			node.Value = expanded
			// Clear Tag for unquoted non-null simple scalars so typed YAML fields
			// (int/bool/duration) decode, while preserving quoted values, null literals,
			// and multiline/comment-bearing strings safely as literal !!str.
			if node.Style == 0 && !isYAMLNullLiteral(expanded) && !strings.ContainsAny(expanded, "\n\r#") {
				node.Tag = ""
			} else {
				node.Tag = "!!str"
			}
		}
		return
	}
	for _, child := range node.Content {
		expandEnvInYAMLNode(child)
	}
}

func newConnectorConfigFromPath(path string) (*config.Config, error) {
	file, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var root yaml.Node
	if err = yaml.Unmarshal(file, &root); err != nil {
		return nil, err
	}
	expandEnvInYAMLNode(&root)

	var c config.Config
	if root.Kind != 0 {
		if err = root.Decode(&c); err != nil {
			return nil, err
		}
	}
	return &c, nil
}

func newConfig(cf any) (*config.Config, error) {
	switch v := cf.(type) {
	case *config.Config:
		if v == nil {
			return nil, errors.New("config cannot be nil")
		}
		return v.Clone(), nil
	case config.Config:
		return v.Clone(), nil
	case string:
		return newConnectorConfigFromPath(v)
	default:
		return nil, errors.New("invalid config")
	}
}

type connectorOptions struct {
	mapper              Mapper
	batchMapper         BatchMapper
	sinkResponseHandler dcpElasticsearch.SinkResponseHandler
	customLogger        *slog.Logger
	metricCollectors    []prometheus.Collector
	loggerSet           bool
}

func newDcpClient(
	dcpCfg *dcpConfig.Dcp,
	cfg *config.Config,
	maxBytes int,
	conn *connector,
	opts connectorOptions,
) (dcp.Dcp, error) {
	// go-dcp's NewBatchDcp runs models.BatchConsumer directly on top of
	// NewTypedDcp, giving typed + micro-batched consumption by default.
	batchCfg := models.BatchConfig{
		MaxEvents:     cfg.Elasticsearch.BatchSizeLimit,
		MaxBytes:      maxBytes,
		FlushInterval: cfg.Elasticsearch.BatchTickerDuration,
		AutoAck:       false,
	}
	if opts.loggerSet {
		return dcp.NewBatchDcpWithLogger(dcpCfg, batchCfg, conn.handleBatch, opts.customLogger)
	}
	return dcp.NewBatchDcp(dcpCfg, batchCfg, conn.handleBatch)
}

func validateCheckpointType(cpType string) error {
	switch cpType {
	case "", "manual":
		return nil
	case "auto":
		logger.Log.Warn("overriding checkpoint.type=\"auto\" with \"manual\" for at-least-once Elasticsearch delivery")
		return nil
	default:
		return fmt.Errorf("checkpoint.type: invalid value %q (expected \"manual\" or \"auto\")", cpType)
	}
}

func newConnector(cf any, opts connectorOptions) (Connector, error) {
	cfg, err := newConfig(cf)
	if err != nil {
		return nil, err
	}
	if opts.mapper == nil && opts.batchMapper == nil {
		return nil, errors.New("mapper cannot be nil")
	}
	if err := cfg.NormalizeElasticsearchClusterKeys(); err != nil {
		return nil, err
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	maxBytes, err := config.ParseBatchByteSizeLimit(cfg.Elasticsearch.BatchByteSizeLimit)
	if err != nil {
		return nil, err
	}
	if err := validateCheckpointType(cfg.Dcp.Checkpoint.Type); err != nil {
		return nil, err
	}

	// go-dcp v1.4.2 clones config in GetConfig(), so Checkpoint.Type must be set
	// before constructing the DCP client for manual checkpointing to take effect.
	cfg.Dcp.Checkpoint.Type = "manual"
	dcpCfg := cfg.Dcp.Clone()

	conn := &connector{
		mapper:               opts.mapper,
		batchMapper:          opts.batchMapper,
		config:               cfg,
		sinkResponseHandler:  opts.sinkResponseHandler,
		shutdownDrainTimeout: defaultConnectorShutdownDrainTimeout,
	}
	conn.tracerComponent.Store(tracing.NewTracerComponent())

	succeeded := false
	defer func() {
		if !succeeded {
			if conn.bulk != nil {
				conn.bulk.Close()
			}
			closeElasticsearchClients(conn.esClients)
			if conn.dcp != nil {
				conn.dcp.Close()
			}
		}
	}()

	dcpClient, err := newDcpClient(dcpCfg, cfg, maxBytes, conn, opts)
	if err != nil {
		logger.Log.Error("Dcp error", "error", err)
		return nil, err
	}
	conn.dcp = dcpClient

	dcpClient.SetMetricCollectors(opts.metricCollectors...)
	printElasticsearchConfiguration(cfg)

	esClients, err := buildElasticsearchClients(cfg)
	if err != nil {
		return nil, err
	}
	conn.esClient = esClients[""]
	conn.esClients = esClients

	conn.bulk, err = bulk.NewBulk(cfg, dcpClient.Commit, esClients, opts.sinkResponseHandler)
	if err != nil {
		return nil, err
	}

	conn.dcp.SetEventHandler(&DcpEventHandler{bulk: conn.bulk})
	dcpClient.SetMetricCollectors(metric.NewMetricCollector(conn.bulk))
	succeeded = true
	return conn, nil
}

type ConnectorBuilder struct {
	mapper              Mapper
	batchMapper         BatchMapper
	config              any
	sinkResponseHandler dcpElasticsearch.SinkResponseHandler
	customLogger        *slog.Logger
	metricCollectors    []prometheus.Collector
	loggerSet           bool
}

func NewConnectorBuilder(config any) *ConnectorBuilder {
	return &ConnectorBuilder{
		config: config,
		mapper: DefaultMapper,
	}
}

func (c *ConnectorBuilder) Build() (Connector, error) {
	return newConnector(c.config, connectorOptions{
		mapper:              c.mapper,
		batchMapper:         c.batchMapper,
		sinkResponseHandler: c.sinkResponseHandler,
		customLogger:        c.customLogger,
		metricCollectors:    c.metricCollectors,
		loggerSet:           c.loggerSet,
	})
}

func (c *ConnectorBuilder) SetMapper(mapper Mapper) *ConnectorBuilder {
	c.mapper = mapper
	c.batchMapper = nil
	return c
}

// SetBatchMapper configures a batch-level mapper invoked on the go-dcp
// BatchConsumer pipeline. Overrides any previously set Mapper.
func (c *ConnectorBuilder) SetBatchMapper(mapper BatchMapper) *ConnectorBuilder {
	c.batchMapper = mapper
	c.mapper = nil
	return c
}

func (c *ConnectorBuilder) SetLogger(l *slog.Logger) *ConnectorBuilder {
	c.customLogger = l
	c.loggerSet = true
	return c
}

func (c *ConnectorBuilder) SetMetricCollectors(collectors ...prometheus.Collector) *ConnectorBuilder {
	c.metricCollectors = append(c.metricCollectors, collectors...)
	return c
}

func (c *ConnectorBuilder) SetSinkResponseHandler(sinkResponseHandler dcpElasticsearch.SinkResponseHandler) *ConnectorBuilder {
	c.sinkResponseHandler = sinkResponseHandler
	return c
}

func buildElasticsearchClients(cfg *config.Config) (map[string]*client.Client, error) {
	clients := make(map[string]*client.Client)

	defaultClient, err := client.NewElasticClientFromElasticsearch(&cfg.Elasticsearch)
	if err != nil {
		return nil, fmt.Errorf("elasticsearch default cluster: %w", err)
	}
	clients[""] = defaultClient

	names := make([]string, 0, len(cfg.Elasticsearch.Clusters))
	for name := range cfg.Elasticsearch.Clusters {
		names = append(names, name)
	}
	sort.Strings(names)

	for _, name := range names {
		es := cfg.Elasticsearch.Clusters[name]
		c, err := client.NewElasticClientFromElasticsearch(&es)
		if err != nil {
			closeElasticsearchClients(clients)
			return nil, fmt.Errorf("elasticsearch cluster %q: %w", name, err)
		}
		clients[name] = c
	}

	return clients, nil
}

func closeElasticsearchClients(clients map[string]*client.Client) {
	for _, c := range clients {
		c.Close()
	}
}

func printElasticsearchConfiguration(cfg *config.Config) {
	printElasticsearchClusterBlock("default", cfg.Elasticsearch)
	names := make([]string, 0, len(cfg.Elasticsearch.Clusters))
	for name := range cfg.Elasticsearch.Clusters {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		printElasticsearchClusterBlock(name, cfg.Elasticsearch.Clusters[name])
	}
}

func printElasticsearchClusterBlock(label string, es config.Elasticsearch) {
	copyES := es.Clone()
	copyES.Password = "*****"
	copyES.Clusters = nil
	copyES.Urls = config.SanitizeURLs(es.Urls)

	configJSON, err := jsoniter.Marshal(copyES)
	if err != nil {
		logger.Log.Error("error while marshaling elasticsearch configuration", "cluster", label, "error", err)
		return
	}

	dst := &bytes.Buffer{}
	if err := json.Compact(dst, configJSON); err != nil {
		logger.Log.Error("error while formatting elasticsearch configuration", "cluster", label, "error", err)
		return
	}

	logger.Log.Info("using elasticsearch cluster config", "cluster", label, "config", dst.String())
}
