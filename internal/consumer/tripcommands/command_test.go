package tripcommands_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/George1487/MalyginGeorge/internal/consumer/tripcommands"
	"github.com/George1487/MalyginGeorge/internal/domain/trip"
	"github.com/George1487/MalyginGeorge/internal/model"
)

const (
	latitudeField         = "latitude"
	longitudeField        = "longitude"
	issuedAtField         = "issued_at"
	processingErrorResult = "processing_error"
)

func commandBody(t *testing.T, commandID uuid.UUID, data model.CreateTripData) []byte {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"command_id": commandID,
		"user_id":    data.UserID,
		"driver_id":  data.DriverID,
		"start_point": map[string]float64{
			latitudeField: data.StartPoint.Latitude, longitudeField: data.StartPoint.Longitude,
		},
		"end_point": map[string]float64{
			latitudeField: data.EndPoint.Latitude, longitudeField: data.EndPoint.Longitude,
		},
		"price": data.Price, issuedAtField: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC),
	})
	require.NoError(t, err)
	return body
}

func TestHandler_Handle(t *testing.T) {
	t.Parallel()
	type mocks struct {
		create *Mockcreator
		tx     *MocktxManager
		inbox  *Mockinbox
	}
	type in struct {
		setup func(t *testing.T, m mocks, ctx context.Context)
	}
	type out struct {
		result string
		err    error
	}
	commandID := uuid.New()
	data := model.CreateTripData{
		UserID: uuid.New(), DriverID: uuid.New(),
		StartPoint: trip.Coordinates{Latitude: 55.75, Longitude: 37.61},
		EndPoint:   trip.Coordinates{Latitude: 55.76, Longitude: 37.62},
		Price:      50000,
	}
	body := commandBody(t, commandID, data)
	storageErr := errors.New("database unavailable")
	transaction := func(m mocks, ctx context.Context) {
		m.tx.EXPECT().Do(gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, fn func(context.Context) error) error {
				return fn(ctx)
			})
	}
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{
			name: "success",
			in: in{setup: func(t *testing.T, m mocks, ctx context.Context) {
				transaction(m, ctx)
				var tripID uuid.UUID
				claim := m.inbox.EXPECT().Claim(ctx, commandID, gomock.Any()).
					DoAndReturn(func(_ context.Context, _, id uuid.UUID) (bool, error) {
						require.NotEqual(t, uuid.Nil, id)
						tripID = id
						return true, nil
					})
				m.create.EXPECT().ExecuteWithID(ctx, gomock.Any(), data).After(claim).
					DoAndReturn(func(_ context.Context, id uuid.UUID, _ model.CreateTripData) (trip.Trip, error) {
						require.Equal(t, tripID, id)
						return trip.Trip{ID: id}, nil
					})
			}},
			out: out{result: "ok"},
		},
		{
			name: "duplicate does not create trip",
			in: in{setup: func(_ *testing.T, m mocks, ctx context.Context) {
				transaction(m, ctx)
				m.inbox.EXPECT().Claim(ctx, commandID, gomock.Any()).Return(false, nil)
			}},
			out: out{result: "duplicate"},
		},
		{
			name: "claim error",
			in: in{setup: func(_ *testing.T, m mocks, ctx context.Context) {
				transaction(m, ctx)
				m.inbox.EXPECT().Claim(ctx, commandID, gomock.Any()).Return(false, storageErr)
			}},
			out: out{result: processingErrorResult, err: storageErr},
		},
		{
			name: "create error",
			in: in{setup: func(_ *testing.T, m mocks, ctx context.Context) {
				transaction(m, ctx)
				claim := m.inbox.EXPECT().Claim(ctx, commandID, gomock.Any()).Return(true, nil)
				m.create.EXPECT().ExecuteWithID(ctx, gomock.Any(), data).After(claim).Return(trip.Trip{}, storageErr)
			}},
			out: out{result: processingErrorResult, err: storageErr},
		},
		{
			name: "busy driver",
			in: in{setup: func(_ *testing.T, m mocks, ctx context.Context) {
				transaction(m, ctx)
				claim := m.inbox.EXPECT().Claim(ctx, commandID, gomock.Any()).Return(true, nil)
				m.create.EXPECT().ExecuteWithID(ctx, gomock.Any(), data).After(claim).Return(trip.Trip{}, trip.ErrDriverBusy)
			}},
			out: out{result: processingErrorResult, err: trip.ErrDriverBusy},
		},
		{
			name: "transaction error",
			in: in{setup: func(_ *testing.T, m mocks, _ context.Context) {
				m.tx.EXPECT().Do(gomock.Any(), gomock.Any()).Return(storageErr)
			}},
			out: out{result: processingErrorResult, err: storageErr},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			m := mocks{create: NewMockcreator(ctrl), tx: NewMocktxManager(ctrl), inbox: NewMockinbox(ctrl)}
			type txKey struct{}
			txCtx := context.WithValue(t.Context(), txKey{}, commandID)
			tt.in.setup(t, m, txCtx)
			handler := tripcommands.NewHandler(m.create, m.tx, m.inbox)

			result, err := handler.Handle(t.Context(), []byte(data.DriverID.String()), body)

			require.Equal(t, tt.out.result, result)
			require.ErrorIs(t, err, tt.out.err)
		})
	}
}

func TestHandler_Handle_InvalidCommand(t *testing.T) {
	t.Parallel()
	const (
		decodeError        = "decode command"
		missingCoordinates = "coordinates require latitude and longitude"
	)
	type in struct {
		key  string
		body func(t *testing.T) []byte
	}
	type out struct {
		message string
	}
	data := model.CreateTripData{
		UserID: uuid.New(), DriverID: uuid.New(),
		StartPoint: trip.Coordinates{Latitude: 55.75, Longitude: 37.61},
		EndPoint:   trip.Coordinates{Latitude: 55.76, Longitude: 37.62},
		Price:      50000,
	}
	body := commandBody(t, uuid.New(), data)
	change := func(field string, value any) func(t *testing.T) []byte {
		return func(t *testing.T) []byte {
			t.Helper()
			var command map[string]any
			require.NoError(t, json.Unmarshal(body, &command))
			command[field] = value
			changed, err := json.Marshal(command)
			require.NoError(t, err)
			return changed
		}
	}
	key := data.DriverID.String()
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{name: "malformed JSON", in: in{key: key, body: func(*testing.T) []byte { return []byte(`{`) }}, out: out{message: decodeError}},
		{name: "invalid key", in: in{key: "invalid", body: func(*testing.T) []byte { return body }}, out: out{message: "invalid command key"}},
		{name: "different driver key", in: in{key: uuid.NewString(), body: func(*testing.T) []byte { return body }}, out: out{message: "invalid command key"}},
		{name: "missing command ID", in: in{key: key, body: change("command_id", nil)}, out: out{message: "command_id"}},
		{name: "invalid command ID", in: in{key: key, body: change("command_id", "invalid")}, out: out{message: decodeError}},
		{name: "missing price", in: in{key: key, body: change("price", nil)}, out: out{message: "price"}},
		{name: "negative price", in: in{key: key, body: change("price", -1)}, out: out{message: trip.ErrInvalidRequest.Error()}},
		{name: "wrong price type", in: in{key: key, body: change("price", "500")}, out: out{message: decodeError}},
		{name: "missing issued at", in: in{key: key, body: change(issuedAtField, nil)}, out: out{message: issuedAtField}},
		{name: "zero issued at", in: in{key: key, body: change(issuedAtField, time.Time{})}, out: out{message: issuedAtField}},
		{name: "invalid issued at", in: in{key: key, body: change(issuedAtField, "yesterday")}, out: out{message: decodeError}},
		{name: "missing user", in: in{key: key, body: change("user_id", nil)}, out: out{message: trip.ErrInvalidRequest.Error()}},
		{name: "missing start point", in: in{key: key, body: change("start_point", nil)}, out: out{message: missingCoordinates}},
		{name: "missing start latitude", in: in{key: key, body: change("start_point", map[string]float64{longitudeField: 37})}, out: out{message: missingCoordinates}},
		{name: "missing start longitude", in: in{key: key, body: change("start_point", map[string]float64{latitudeField: 55})}, out: out{message: missingCoordinates}},
		{name: "missing end point", in: in{key: key, body: change("end_point", nil)}, out: out{message: missingCoordinates}},
		{name: "missing end latitude", in: in{key: key, body: change("end_point", map[string]float64{longitudeField: 37})}, out: out{message: missingCoordinates}},
		{name: "missing end longitude", in: in{key: key, body: change("end_point", map[string]float64{latitudeField: 55})}, out: out{message: missingCoordinates}},
		{name: "latitude out of range", in: in{key: key, body: change("start_point", map[string]float64{latitudeField: 91, longitudeField: 37})}, out: out{message: trip.ErrInvalidRequest.Error()}},
		{name: "longitude out of range", in: in{key: key, body: change("end_point", map[string]float64{latitudeField: 55, longitudeField: -181})}, out: out{message: trip.ErrInvalidRequest.Error()}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			handler := tripcommands.NewHandler(NewMockcreator(ctrl), NewMocktxManager(ctrl), NewMockinbox(ctrl))

			result, err := handler.Handle(t.Context(), []byte(tt.in.key), tt.in.body(t))

			require.Equal(t, "invalid_command", result)
			require.ErrorContains(t, err, tt.out.message)
		})
	}
}
