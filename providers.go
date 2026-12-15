//go:build !objectio_no_gcs

package streamiofilereceiver

import (
	"github.com/AlexAslan/streamio/objectio"
	"github.com/AlexAslan/streamio/objectio/providers/aws"
	"github.com/AlexAslan/streamio/objectio/providers/azure"
	"github.com/AlexAslan/streamio/objectio/providers/gcp"
)

// providers returns the object stores this build can read from.
func providers() []objectio.Provider {
	return []objectio.Provider{aws.New(), azure.New(), gcp.New()}
}
