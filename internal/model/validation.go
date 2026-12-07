package model

import (
	"time"

	"github.com/google/uuid"

	"github.com/George1487/MalyginGeorge/internal/domain/trip"
)

func (d CreateTripData) Validate() error {
	if d.UserID == uuid.Nil || d.DriverID == uuid.Nil || d.Price < 0 || !d.StartPoint.Valid() || !d.EndPoint.Valid() {
		return trip.ErrInvalidRequest
	}
	return nil
}

func (d CreatePosition) Validate() error {
	point := trip.Coordinates{Latitude: d.Latitude, Longitude: d.Longitude}
	if !point.Valid() || d.RecordedAt.IsZero() || d.RecordedAt.After(time.Now().Add(time.Minute)) {
		return trip.ErrInvalidRequest
	}
	return nil
}
