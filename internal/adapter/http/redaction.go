package http

import (
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/pkg/sensitive"
)

func redactIfConfigured[T proto.Message](redactor *sensitive.Service, message T) T {
	if redactor == nil {
		return message
	}

	return sensitive.RedactWith(redactor, message)
}
