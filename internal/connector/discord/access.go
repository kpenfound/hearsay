package discord

import (
	"errors"

	"github.com/kpenfound/hearsay/internal/connector"
)

// AcceptedAccess implements [connector.AccessClaimer]. Every acceptance of this
// source is a normalized event.
func (c *Connector) AcceptedAccess(string, []byte) ([]connector.AccessClaim, error) {
	return nil, errors.New("this source accepts only normalized events")
}

// AccessModel implements [connector.AccessClaimer]. A message id names no
// channel, so artifacts are proven one by one.
func (c *Connector) AccessModel() connector.AccessModel { return connector.AccessModel{} }
