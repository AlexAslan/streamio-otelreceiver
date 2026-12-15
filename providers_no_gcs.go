//go:build objectio_no_gcs

package streamiofilereceiver

import (
	"github.com/AlexAslan/streamio/objectio"
	"github.com/AlexAslan/streamio/objectio/providers/aws"
	"github.com/AlexAslan/streamio/objectio/providers/azure"
)

// providers returns the object stores this build can read from; the released collector leaves out Google
// Cloud Storage, whose SDK adds about 17 MB.
func providers() []objectio.Provider {
	return []objectio.Provider{aws.New(), azure.New()}
}
