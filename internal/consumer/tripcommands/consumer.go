package tripcommands

import (
	"context"
	"log/slog"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"golang.org/x/sync/errgroup"

	"github.com/George1487/MalyginGeorge/internal/config"
	"github.com/George1487/MalyginGeorge/internal/infra/kafka"
	"github.com/George1487/MalyginGeorge/internal/infra/telemetry"
)

type Consumer struct {
	broker  *kafka.Broker
	handler *Handler
	cfg     *config.Config
	metrics *telemetry.TransportMetrics
	logger  *slog.Logger
}

func New(b *kafka.Broker, h *Handler, cfg *config.Config, m *telemetry.TransportMetrics, log *slog.Logger) *Consumer {
	return &Consumer{broker: b, handler: h, cfg: cfg, metrics: m, logger: log}
}

func (c *Consumer) Run(pollCtx, workCtx context.Context) {
	var wg sync.WaitGroup
	wg.Go(func() { c.monitorLag(pollCtx) })
	defer wg.Wait()
	for pollCtx.Err() == nil {
		batch := c.broker.Client.PollRecords(pollCtx, c.cfg.ConsumerWorkers)
		for _, e := range batch.Errors() {
			if pollCtx.Err() == nil {
				c.logger.WarnContext(pollCtx, "Kafka fetch failed", "topic", e.Topic, "partition", e.Partition, "error", e.Err)
			}
		}
		c.processBatch(pollCtx, workCtx, batch)
		c.broker.Client.AllowRebalance()
	}
}

// A partition advances only through its contiguous prefix of acknowledged records.
type progress struct{ first, last, pending *kgo.Record }

func (c *Consumer) processBatch(pollCtx, workCtx context.Context, batch kgo.Fetches) {
	var parts []*progress
	var workers errgroup.Group
	workers.SetLimit(c.cfg.ConsumerWorkers)
	batch.EachPartition(func(p kgo.FetchTopicPartition) {
		if len(p.Records) == 0 {
			return
		}
		pos := &progress{first: p.Records[0]}
		parts = append(parts, pos)
		workers.Go(func() error {
			for _, r := range p.Records {
				if pollCtx.Err() != nil || !c.process(workCtx, r) {
					pos.pending = r
					break
				}
				pos.last = r
			}
			return nil
		})
	})
	_ = workers.Wait()
	var ready []*kgo.Record
	for _, p := range parts {
		if p.last != nil {
			ready = append(ready, p.last)
		}
	}
	var commitErr error
	if len(ready) > 0 {
		ctx, cancel := context.WithTimeout(workCtx, c.cfg.BrokerTimeout)
		commitErr = c.broker.Client.CommitRecords(ctx, ready...)
		cancel()
		if commitErr != nil {
			c.logger.ErrorContext(workCtx, "Kafka offset commit failed", "error", commitErr)
		}
	}
	rewind := make(map[string]map[int32]kgo.EpochOffset)
	for _, p := range parts {
		r := p.pending
		if commitErr != nil {
			r = p.first
		}
		if r != nil {
			if rewind[r.Topic] == nil {
				rewind[r.Topic] = make(map[int32]kgo.EpochOffset)
			}
			rewind[r.Topic][r.Partition] = kgo.EpochOffset{Epoch: r.LeaderEpoch, Offset: r.Offset}
		}
	}
	if len(rewind) > 0 {
		c.broker.Client.SetOffsets(rewind)
	}
}

func (c *Consumer) process(ctx context.Context, r *kgo.Record) bool {
	dbCtx, cancel := context.WithTimeout(ctx, c.cfg.DatabaseQueryTimeout)
	result, err := c.handler.Handle(dbCtx, r.Key, r.Value)
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			return false
		}
		headers := slices.Clone(r.Headers)
		headers = append(headers,
			kgo.RecordHeader{Key: "dlq.reason", Value: []byte(result)},
			kgo.RecordHeader{Key: "dlq.error", Value: []byte(err.Error())},
			kgo.RecordHeader{Key: "dlq.original_topic", Value: []byte(r.Topic)},
			kgo.RecordHeader{Key: "dlq.original_partition", Value: []byte(strconv.Itoa(int(r.Partition)))},
			kgo.RecordHeader{Key: "dlq.original_offset", Value: []byte(strconv.FormatInt(r.Offset, 10))},
			kgo.RecordHeader{Key: "dlq.occurred_at", Value: []byte(time.Now().UTC().Format(time.RFC3339Nano))},
		)
		c.logger.ErrorContext(ctx, "sending command to DLQ", "partition", r.Partition, "offset", r.Offset, "reason", result, "error", err)
		if sendErr := c.broker.Publish(ctx, &kgo.Record{Topic: c.cfg.TripCommandsDLQTopic, Key: r.Key, Value: r.Value, Headers: headers}); sendErr != nil {
			c.logger.ErrorContext(ctx, "DLQ publish failed", "partition", r.Partition, "offset", r.Offset, "error", sendErr)
			return false
		}
		result = "dlq"
	}
	c.metrics.Consumed(ctx, result)
	return true
}

func (c *Consumer) monitorLag(ctx context.Context) {
	admin := kadm.NewClient(c.broker.Client)
	tick := time.NewTicker(c.cfg.LagInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			query, cancel := context.WithTimeout(ctx, c.cfg.BrokerTimeout)
			groups, err := admin.Lag(query, c.cfg.ConsumerGroup)
			cancel()
			group, ok := groups[c.cfg.ConsumerGroup]
			if err == nil && ok && group.Error() == nil {
				c.metrics.Lag(ctx, group.Lag.Total())
			}
		}
	}
}
