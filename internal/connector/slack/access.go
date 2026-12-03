package slack

import (
	"errors"

	"github.com/kpenfound/hearsay/internal/connector"
)

// AcceptedAccess implements [connector.AccessClaimer]. Every acceptance of this
// source is a normalized event.
func (c *Connector) AcceptedAccess(string, []byte) ([]connector.AccessClaim, error) {
	return nil, errors.New("this source accepts only normalized events")
}

// AccessModel implements [connector.AccessClaimer]. Artifact ids begin with
// their channel id.
func (c *Connector) AccessModel() connector.AccessModel { return connector.AccessModel{Placed: true} }
