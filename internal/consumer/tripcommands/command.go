package tripcommands

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/George1487/MalyginGeorge/internal/domain/trip"
	"github.com/George1487/MalyginGeorge/internal/model"
)

type point struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

func (p point) coordinates() (trip.Coordinates, error) {
	if p.Latitude == nil || p.Longitude == nil {
		return trip.Coordinates{}, errors.New("coordinates require latitude and longitude")
	}
	return trip.Coordinates{Latitude: *p.Latitude, Longitude: *p.Longitude}, nil
}

type CreateTripCommand struct {
	CommandID  uuid.UUID `json:"command_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	StartPoint point     `json:"start_point"`
	EndPoint   point     `json:"end_point"`
	Price      *int64    `json:"price"`
	IssuedAt   time.Time `json:"issued_at"`
}

//go:generate go tool mockgen -source=command.go -destination=command_mocks_test.go -package=tripcommands_test

type creator interface {
	ExecuteWithID(context.Context, uuid.UUID, model.CreateTripData) (trip.Trip, error)
}
type txManager interface {
	Do(context.Context, func(context.Context) error) error
}
type inbox interface {
	Claim(context.Context, uuid.UUID, uuid.UUID) (bool, error)
}
type Handler struct {
	create creator
	tx     txManager
	inbox  inbox
}

func NewHandler(create creator, tx txManager, inbox inbox) *Handler {
	return &Handler{create: create, tx: tx, inbox: inbox}
}

func decode(key, body []byte) (uuid.UUID, model.CreateTripData, error) {
	var c CreateTripCommand
	var data model.CreateTripData
	if err := json.Unmarshal(body, &c); err != nil {
		return uuid.Nil, data, fmt.Errorf("decode command: %w", err)
	}
	driver, err := uuid.Parse(string(key))
	if err != nil || driver != c.DriverID || c.CommandID == uuid.Nil || c.Price == nil || c.IssuedAt.IsZero() {
		return uuid.Nil, data, errors.New("invalid command key, command_id, price or issued_at")
	}
	start, err := c.StartPoint.coordinates()
	if err != nil {
		return uuid.Nil, data, err
	}
	end, err := c.EndPoint.coordinates()
	if err != nil {
		return uuid.Nil, data, err
	}
	data = model.CreateTripData{UserID: c.UserID, DriverID: c.DriverID, StartPoint: start, EndPoint: end, Price: *c.Price}
	return c.CommandID, data, data.Validate()
}

func (h *Handler) Handle(ctx context.Context, key, body []byte) (string, error) {
	commandID, data, err := decode(key, body)
	if err != nil {
		return "invalid_command", err
	}
	result := "ok"
	err = h.tx.Do(ctx, func(ctx context.Context) error {
		tripID := uuid.New()
		claimed, err := h.inbox.Claim(ctx, commandID, tripID)
		if err != nil {
			return fmt.Errorf("claim command: %w", err)
		}
		if !claimed {
			result = "duplicate"
			return nil
		}
		_, err = h.create.ExecuteWithID(ctx, tripID, data)
		return err
	})
	if err != nil {
		return "processing_error", err
	}
	return result, nil
}
