//go:build integration

package tripcommands_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/ory/dockertest/v3"
	"github.com/ory/dockertest/v3/docker"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/George1487/MalyginGeorge/internal/config"
	"github.com/George1487/MalyginGeorge/internal/consumer/tripcommands"
	"github.com/George1487/MalyginGeorge/internal/domain/trip"
	api "github.com/George1487/MalyginGeorge/internal/generated"
	finishhandler "github.com/George1487/MalyginGeorge/internal/http/trip/finish"
	"github.com/George1487/MalyginGeorge/internal/infra/kafka"
	"github.com/George1487/MalyginGeorge/internal/infra/postgres/transaction"
	"github.com/George1487/MalyginGeorge/internal/infra/telemetry"
	"github.com/George1487/MalyginGeorge/internal/model"
	"github.com/George1487/MalyginGeorge/internal/repository/commands"
	outboxrepo "github.com/George1487/MalyginGeorge/internal/repository/outbox"
	triprepo "github.com/George1487/MalyginGeorge/internal/repository/trip"
	"github.com/George1487/MalyginGeorge/internal/resilience"
	"github.com/George1487/MalyginGeorge/internal/testenv"
	"github.com/George1487/MalyginGeorge/internal/usecase/trip/create"
	"github.com/George1487/MalyginGeorge/internal/usecase/trip/finish"
	"github.com/George1487/MalyginGeorge/internal/worker/outbox"
)

type testEnvironment struct {
	db     *pgxpool.Pool
	broker string
	pause  func(*testing.T) func()
}

func startEnvironment(t *testing.T) testEnvironment {
	t.Helper()
	db := testenv.Postgres(t, "../../../migrations")
	pool := testenv.Docker(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	_, port, err := net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)
	require.NoError(t, listener.Close())
	brokerAddr := net.JoinHostPort("127.0.0.1", port)
	redpanda := testenv.Run(t, pool, &dockertest.RunOptions{
		Repository: "redpandadata/redpanda", Tag: "v24.3.9",
		Cmd: []string{
			"redpanda", "start", "--mode", "dev-container", "--smp", "1", "--memory", "512M",
			"--reserve-memory", "0M", "--overprovisioned",
			"--kafka-addr", "0.0.0.0:9092", "--advertise-kafka-addr", brokerAddr,
		},
		ExposedPorts: []string{"9092/tcp"},
		PortBindings: map[docker.Port][]docker.PortBinding{
			"9092/tcp": {{HostIP: "127.0.0.1", HostPort: port}},
		},
	})
	client, err := kgo.NewClient(kgo.SeedBrokers(brokerAddr))
	require.NoError(t, err)
	t.Cleanup(client.Close)
	require.NoError(t, pool.Retry(func() error {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		return client.Ping(ctx)
	}))
	pause := func(t *testing.T) func() {
		t.Helper()
		require.NoError(t, pool.Client.PauseContainer(redpanda.Container.ID))
		resume := sync.OnceFunc(func() { require.NoError(t, pool.Client.UnpauseContainer(redpanda.Container.ID)) })
		t.Cleanup(resume)
		return resume
	}
	return testEnvironment{db: db, broker: brokerAddr, pause: pause}
}

type testConsumer struct {
	env    testEnvironment
	cfg    *config.Config
	client *kgo.Client
	admin  *kadm.Client
}

func startConsumer(t *testing.T, env testEnvironment) testConsumer {
	t.Helper()
	suffix := uuid.NewString()
	cfg := &config.Config{
		BrokerBrokers: []string{env.broker}, ConsumerGroup: "trip-service-" + suffix,
		TripCommandsTopic: "trip.commands.v1." + suffix, TripCommandsDLQTopic: "trip.commands.v1.dlq." + suffix,
		TripEventsTopic: "trip.events.v1." + suffix,
		BrokerTimeout:   5 * time.Second, DatabaseQueryTimeout: 5 * time.Second,
		ConsumerWorkers: 4, LagInterval: time.Hour,
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(env.broker), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	require.NoError(t, err)
	t.Cleanup(client.Close)
	admin := kadm.NewClient(client)
	created, err := admin.CreateTopics(t.Context(), 1, 1, nil, cfg.TripCommandsTopic, cfg.TripCommandsDLQTopic, cfg.TripEventsTopic)
	require.NoError(t, err)
	for _, topic := range created {
		require.NoError(t, topic.Err)
	}
	metrics, err := telemetry.NewTransportMetrics()
	require.NoError(t, err)
	broker, err := kafka.New(cfg, metrics, resilience.NewRetrier(3, 100*time.Millisecond, 2*time.Second, 2, 0))
	require.NoError(t, err)
	t.Cleanup(broker.Client.Close)
	repo := triprepo.New(env.db)
	tx := transaction.NewPgxTxManager(env.db)
	handler := tripcommands.NewHandler(create.New(repo, repo, tx, nil), tx, commands.Inbox{})
	consumer := tripcommands.New(broker, handler, cfg, metrics, slog.New(slog.NewTextHandler(io.Discard, nil)))
	pollCtx, cancelPoll := context.WithCancel(context.Background())
	workCtx, cancelWork := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		consumer.Run(pollCtx, workCtx)
	}()
	t.Cleanup(func() {
		cancelPoll()
		timer := time.NewTimer(10 * time.Second)
		defer timer.Stop()
		defer cancelWork()
		select {
		case <-done:
		case <-timer.C:
			cancelWork()
			t.Error("consumer did not stop after poll context cancellation")
			<-done
		}
	})
	return testConsumer{env: env, cfg: cfg, client: client, admin: admin}
}

func (c testConsumer) publish(t *testing.T, key, body []byte, headers ...kgo.RecordHeader) *kgo.Record {
	t.Helper()
	r := &kgo.Record{Topic: c.cfg.TripCommandsTopic, Partition: 0, Key: key, Value: body, Headers: headers}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.NoError(t, c.client.ProduceSync(ctx, r).FirstErr())
	return r
}

func (c testConsumer) waitCommit(t *testing.T, r *kgo.Record) {
	t.Helper()
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		offsets, err := c.admin.FetchOffsets(ctx, c.cfg.ConsumerGroup)
		require.NoError(collect, err)
		committed := offsets[r.Topic][r.Partition]
		require.NoError(collect, committed.Err)
		require.Equal(collect, r.Offset+1, committed.At)
	}, 20*time.Second, 50*time.Millisecond)
}

func (c testConsumer) readDLQ(t *testing.T) *kgo.Record {
	t.Helper()
	return c.readTopic(t, c.cfg.TripCommandsDLQTopic)
}

func (c testConsumer) readTopic(t *testing.T, topic string) *kgo.Record {
	t.Helper()
	reader, err := kgo.NewClient(kgo.SeedBrokers(c.env.broker),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().AtStart()}}))
	require.NoError(t, err)
	t.Cleanup(reader.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	fetches := reader.PollRecords(ctx, 1)
	require.Empty(t, fetches.Errors())
	require.Len(t, fetches.Records(), 1)
	return fetches.Records()[0]
}

func (c testConsumer) assertTrip(t *testing.T, commandID uuid.UUID, data model.CreateTripData) uuid.UUID {
	t.Helper()
	var id uuid.UUID
	require.NoError(t, c.env.db.QueryRow(t.Context(), "SELECT trip_id FROM processed_commands WHERE command_id = $1", commandID).Scan(&id))
	got, err := triprepo.New(c.env.db).GetTrip(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, data.UserID, got.UserID)
	require.Equal(t, data.DriverID, got.DriverID)
	require.Equal(t, data.StartPoint, got.StartPoint)
	require.Equal(t, data.EndPoint, got.EndPoint)
	require.Equal(t, data.Price, got.Price)
	require.Equal(t, trip.StatusActive, got.Status)
	require.False(t, got.StartedAt.IsZero())
	require.Nil(t, got.FinishedAt)
	var historyCount int
	require.NoError(t, c.env.db.QueryRow(t.Context(), "SELECT count(*) FROM trip_status_history WHERE trip_id = $1 AND to_status = 'active'", id).Scan(&historyCount))
	require.Equal(t, 1, historyCount)
	return id
}

func (c testConsumer) assertDLQ(t *testing.T, original *kgo.Record, reason string) {
	t.Helper()
	dlq := c.readDLQ(t)
	require.Equal(t, original.Key, dlq.Key)
	require.Equal(t, original.Value, dlq.Value)
	headers := make(map[string]string)
	for _, header := range dlq.Headers {
		headers[header.Key] = string(header.Value)
	}
	require.Equal(t, reason, headers["dlq.reason"])
	require.NotEmpty(t, headers["dlq.error"])
	require.Equal(t, original.Topic, headers["dlq.original_topic"])
	require.Equal(t, strconv.Itoa(int(original.Partition)), headers["dlq.original_partition"])
	require.Equal(t, strconv.FormatInt(original.Offset, 10), headers["dlq.original_offset"])
	occurred, err := time.Parse(time.RFC3339Nano, headers["dlq.occurred_at"])
	require.NoError(t, err)
	require.WithinDuration(t, time.Now(), occurred, time.Minute)
	for _, header := range original.Headers {
		require.Equal(t, string(header.Value), headers[header.Key])
	}
}

type tripCounter struct{ created int }

func (c *tripCounter) TripCreated(context.Context) { c.created++ }

func TestConsumer_Run(t *testing.T) {
	env := startEnvironment(t)

	t.Run("trip metric follows outer commit", func(t *testing.T) {
		tx := transaction.NewPgxTxManager(env.db)
		repo := triprepo.New(env.db)
		counter := &tripCounter{}
		inbox := commands.Inbox{}
		handler := tripcommands.NewHandler(create.New(repo, repo, tx, counter), tx, inbox)
		data := model.CreateTripData{UserID: uuid.New(), DriverID: uuid.New(), Price: 100}
		key := []byte(data.DriverID.String())
		body := commandBody(t, uuid.New(), data)

		err := tx.Do(t.Context(), func(ctx context.Context) error {
			_, err := handler.Handle(ctx, key, body)
			if err != nil {
				return err
			}
			assert.Zero(t, counter.created)
			// A missing trip violates the deferred foreign key only at commit.
			_, err = inbox.Claim(ctx, uuid.New(), uuid.New())
			return err
		})
		require.ErrorContains(t, err, "23503")
		require.Zero(t, counter.created)

		result, err := handler.Handle(t.Context(), key, body)
		require.NoError(t, err)
		require.Equal(t, "ok", result)
		require.Equal(t, 1, counter.created)

		result, err = handler.Handle(t.Context(), key, body)
		require.NoError(t, err)
		require.Equal(t, "duplicate", result)
		require.Equal(t, 1, counter.created)
	})

	t.Run("valid command creates trip", func(t *testing.T) {
		consumer := startConsumer(t, env)
		commandID := uuid.New()
		data := model.CreateTripData{
			UserID: uuid.New(), DriverID: uuid.New(),
			StartPoint: trip.Coordinates{Latitude: 55.75, Longitude: 37.61},
			EndPoint:   trip.Coordinates{Latitude: 55.76, Longitude: 37.62}, Price: 50000,
		}
		r := consumer.publish(t, []byte(data.DriverID.String()), commandBody(t, commandID, data))
		consumer.waitCommit(t, r)
		consumer.assertTrip(t, commandID, data)
	})

	t.Run("duplicate does not create second trip or DLQ record", func(t *testing.T) {
		consumer := startConsumer(t, env)
		commandID := uuid.New()
		data := model.CreateTripData{UserID: uuid.New(), DriverID: uuid.New(), Price: 0}
		body := commandBody(t, commandID, data)
		first := consumer.publish(t, []byte(data.DriverID.String()), body)
		consumer.waitCommit(t, first)
		id := consumer.assertTrip(t, commandID, data)

		second := consumer.publish(t, []byte(data.DriverID.String()), body)
		consumer.waitCommit(t, second)
		require.Equal(t, id, consumer.assertTrip(t, commandID, data))
		var count int
		require.NoError(t, env.db.QueryRow(t.Context(), "SELECT count(*) FROM trips WHERE driver_id = $1", data.DriverID).Scan(&count))
		require.Equal(t, 1, count)
		ends, err := consumer.admin.ListEndOffsets(t.Context(), consumer.cfg.TripCommandsDLQTopic)
		require.NoError(t, err)
		require.NoError(t, ends[consumer.cfg.TripCommandsDLQTopic][0].Err)
		require.Zero(t, ends[consumer.cfg.TripCommandsDLQTopic][0].Offset)
	})

	t.Run("invalid message goes to DLQ and next command is processed", func(t *testing.T) {
		consumer := startConsumer(t, env)
		commandID := uuid.New()
		data := model.CreateTripData{UserID: uuid.New(), DriverID: uuid.New(), Price: 500}
		key := []byte(data.DriverID.String())
		bad := consumer.publish(t, key, []byte(`{"broken":`), kgo.RecordHeader{Key: "content-type", Value: []byte("application/json")})
		next := consumer.publish(t, key, commandBody(t, commandID, data))
		consumer.waitCommit(t, next)
		consumer.assertDLQ(t, bad, "invalid_command")
		consumer.assertTrip(t, commandID, data)
	})

	t.Run("creation failure rolls back command and next command is processed", func(t *testing.T) {
		consumer := startConsumer(t, env)
		data := model.CreateTripData{UserID: uuid.New(), DriverID: uuid.New(), Price: 500}
		firstID, failedID, nextID := uuid.New(), uuid.New(), uuid.New()
		first := consumer.publish(t, []byte(data.DriverID.String()), commandBody(t, firstID, data))
		consumer.waitCommit(t, first)
		consumer.assertTrip(t, firstID, data)

		bad := consumer.publish(t, []byte(data.DriverID.String()), commandBody(t, failedID, data))
		nextData := data
		nextData.DriverID = uuid.New()
		next := consumer.publish(t, []byte(nextData.DriverID.String()), commandBody(t, nextID, nextData))
		consumer.waitCommit(t, next)
		consumer.assertDLQ(t, bad, "processing_error")
		consumer.assertTrip(t, nextID, nextData)
		var count int
		require.NoError(t, env.db.QueryRow(t.Context(), "SELECT count(*) FROM processed_commands WHERE command_id = $1", failedID).Scan(&count))
		require.Zero(t, count)
		require.NoError(t, env.db.QueryRow(t.Context(), "SELECT count(*) FROM trips WHERE driver_id = $1", data.DriverID).Scan(&count))
		require.Equal(t, 1, count)
	})

	t.Run("transactional outbox", func(t *testing.T) { testOutbox(t, env) })
}

func testOutbox(t *testing.T, env testEnvironment) {
	t.Helper()
	type in struct {
		setup func(*testing.T) func()
	}
	type out struct {
		afterPoll func(*testing.T, uuid.UUID, func())
		attempts  int
	}
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{
			name: "finish publishes completion event",
			in:   in{setup: func(*testing.T) func() { return func() {} }},
			out:  out{afterPoll: func(*testing.T, uuid.UUID, func()) {}},
		},
		{
			name: "HTTP 200 while broker paused and delivery after recovery",
			in:   in{setup: env.pause},
			out: out{attempts: 1, afterPoll: func(t *testing.T, id uuid.UUID, recoverBroker func()) {
				var deferred bool
				require.NoError(t, env.db.QueryRow(t.Context(), `
                    SELECT published_at IS NULL AND attempts=1 AND length(last_error)>0 AND next_attempt_at>now()
                    FROM outbox_events WHERE id=$1`, id).Scan(&deferred))
				require.True(t, deferred)
				recoverBroker()
				// Advance the persisted retry schedule without sleeping.
				_, err := env.db.Exec(t.Context(), "UPDATE outbox_events SET next_attempt_at=now() WHERE id=$1", id)
				require.NoError(t, err)
			}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			consumer := startConsumer(t, env)
			commandID := uuid.New()
			data := model.CreateTripData{UserID: uuid.New(), DriverID: uuid.New(), Price: 500}
			r := consumer.publish(t, []byte(data.DriverID.String()), commandBody(t, commandID, data))
			consumer.waitCommit(t, r)
			id := consumer.assertTrip(t, commandID, data)
			repo := triprepo.New(env.db)
			tx := transaction.NewPgxTxManager(env.db)
			store := outboxrepo.New(env.db)
			uc := finish.New(repo, repo, store, tx, nil)
			metrics, err := telemetry.NewTransportMetrics()
			require.NoError(t, err)
			cfg := *consumer.cfg
			cfg.BrokerTimeout = time.Second
			retry := resilience.NewRetrier(3, time.Minute, time.Minute, 2, 0)
			broker, err := kafka.New(&cfg, metrics, retry)
			require.NoError(t, err)
			t.Cleanup(broker.Client.Close)
			worker := outbox.New(store, tx, kafka.NewEventPublisher(broker, cfg.TripEventsTopic), retry.Delay, metrics, slog.Default(), 10, 5*time.Second)

			resume := tt.in.setup(t)
			recorder := httptest.NewRecorder()
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/v1/trips/"+id.String()+"/finish", nil)
			finishhandler.New(uc).Handle(recorder, request, id)
			require.Equal(t, http.StatusOK, recorder.Code)
			var response api.Trip
			require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
			require.Equal(t, id, response.Id)
			require.Equal(t, api.Completed, response.Status)
			completed, err := repo.GetTrip(t.Context(), id)
			require.NoError(t, err)
			require.Equal(t, trip.StatusCompleted, completed.Status)
			require.NotNil(t, completed.FinishedAt)
			var eventID uuid.UUID
			var payload []byte
			require.NoError(t, env.db.QueryRow(t.Context(), `
                SELECT id,payload FROM outbox_events
                WHERE aggregate_type='trip' AND aggregate_id=$1 AND published_at IS NULL AND attempts=0`, id).Scan(&eventID, &payload))

			require.NoError(t, worker.Poll(t.Context()))
			tt.out.afterPoll(t, eventID, resume)
			require.NoError(t, worker.Poll(t.Context()))
			var attempts int
			require.NoError(t, env.db.QueryRow(t.Context(), `
                SELECT attempts FROM outbox_events WHERE id=$1 AND published_at IS NOT NULL AND last_error IS NULL`, eventID).Scan(&attempts))
			require.Equal(t, tt.out.attempts, attempts)
			record := consumer.readTopic(t, cfg.TripEventsTopic)
			require.Equal(t, payload, record.Value)
			require.Equal(t, []byte(id.String()), record.Key)
			var event model.TripCompletedEvent
			require.NoError(t, json.Unmarshal(record.Value, &event))
			require.Equal(t, eventID, event.EventID)
			require.Equal(t, "trip.completed", event.EventType)
			require.Equal(t, id, event.TripID)
			require.Equal(t, completed.UserID, event.UserID)
			require.Equal(t, completed.DriverID, event.DriverID)
			require.Equal(t, completed.Price, event.Price)
			require.True(t, completed.StartedAt.Equal(event.StartedAt))
			require.True(t, completed.FinishedAt.Equal(event.FinishedAt))
			require.True(t, event.OccurredAt.Equal(event.FinishedAt))
			headers := make(map[string]string)
			for _, header := range record.Headers {
				headers[header.Key] = string(header.Value)
			}
			require.Equal(t, map[string]string{
				"event_type": "trip.completed", "event_id": eventID.String(), "content-type": "application/json",
			}, headers)
		})
	}
}
