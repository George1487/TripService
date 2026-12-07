package commands

import (
	"context"
	"errors"

	"github.com/google/uuid"

	"github.com/George1487/MalyginGeorge/internal/infra/postgres/transaction"
)

type Inbox struct{}

func (Inbox) Claim(ctx context.Context, commandID, tripID uuid.UUID) (bool, error) {
	tx, ok := transaction.TxFromContext(ctx)
	if !ok {
		return false, errors.New("inbox claim requires transaction")
	}
	tag, err := tx.Exec(ctx, `INSERT INTO processed_commands(command_id,trip_id) VALUES ($1,$2) ON CONFLICT (command_id) DO NOTHING`, commandID, tripID)
	return tag.RowsAffected() == 1, err
}
