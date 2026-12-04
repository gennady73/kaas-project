package main

import (
	"errors"
	"fmt"

	k "github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

const (
	// Keep native sizing separate from the 4KiB application value limit.
	consumerMessageMaxBytes = 3 * 1024 * 1024
	consumerFetchMaxBytes   = 4 * 1024 * 1024
)

// initFailure deliberately retains no cause, config, credential, URL or raw message.
// It has no Unwrap method: loggers cannot recover a credential-bearing SDK error.
type initFailure struct {
	stage    string
	category string
	code     *int
}

func (d initFailure) Error() string {
	if d.code != nil {
		return fmt.Sprintf("%s:%s native_code=%d", d.stage, d.category, *d.code)
	}
	return d.stage + ":" + d.category
}

func sanitizedInitFailure(stage string, cause error) initFailure {
	switch stage {
	case "consumer_init", "producer_init", "admin_init":
	default:
		stage = "client_init"
	}
	d := initFailure{stage: stage, category: "unknown"}
	var native k.Error
	var pointer *k.Error
	switch {
	case errors.As(cause, &native):
	case errors.As(cause, &pointer) && pointer != nil:
		native = *pointer
	default:
		return d
	}
	code := int(native.Code())
	d.code = &code
	switch native.Code() {
	case k.ErrInvalidArg:
		d.category = "invalid_configuration"
	case k.ErrSsl:
		d.category = "tls_initialization"
	case k.ErrAuthentication:
		d.category = "authentication"
	default:
		d.category = "native_error"
	}
	return d
}

func recordInitFailure(j *Journal, stage string, cause error) error {
	d := sanitizedInitFailure(stage, cause)
	fields := map[string]any{
		"component": d.stage, "category": d.category,
		"consumer_message_max_bytes":         consumerMessageMaxBytes,
		"consumer_partition_fetch_max_bytes": consumerFetchMaxBytes,
		"consumer_fetch_max_bytes":           consumerFetchMaxBytes,
	}
	if d.code != nil {
		fields["native_code"] = *d.code
	}
	if j.event("client_init_failed", fields) != nil {
		return errors.New(d.Error() + ":evidence_unavailable")
	}
	return d
}
