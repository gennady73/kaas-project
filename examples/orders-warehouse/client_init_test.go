package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	k "github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// These checks do not call NewConsumer/NewProducer or construct any network client.
func TestConsumerSizingAndDeliveryGuards(t *testing.T) {
	path := filepath.Join(t.TempDir(), "password")
	if e := os.WriteFile(path, []byte("fake-local-only-password"), 0600); e != nil {
		t.Fatal(e)
	}
	c := Config{ConsumerPassword: path, ProducerPassword: path}
	consumer, e := clientConfig(c, false)
	if e != nil {
		t.Fatal(e)
	}
	message := consumer["message.max.bytes"].(int)
	partition := consumer["fetch.message.max.bytes"].(int)
	fetch := consumer["fetch.max.bytes"].(int)
	if message < 3145728 || fetch < message || fetch < partition || fetch > 4194304 {
		t.Fatal("native buffer invariant or bounded envelope violated")
	}
	if consumer["enable.auto.commit"] != false || consumer["enable.auto.offset.store"] != false || consumer["allow.auto.create.topics"] != false {
		t.Fatal("consumer safeguards changed")
	}
	producer, e := clientConfig(c, true)
	if e != nil {
		t.Fatal(e)
	}
	if producer["acks"] != "all" || producer["message.send.max.retries"] != 0 || producer["message.max.bytes"] != 65536 {
		t.Fatal("producer delivery contract changed")
	}
}

func TestInitFailureRedactsCausesAndUnknownStage(t *testing.T) {
	sensitive := "password=secret-canary Bearer token-canary https://user:password@host/private"
	native := k.NewError(k.ErrInvalidArg, sensitive, false)
	cases := []struct {
		stage string
		err   error
		want  string
	}{
		{"consumer_init", native, "consumer_init:invalid_configuration"},
		{"producer_init", fmt.Errorf("%s: %w", sensitive, native), "producer_init:invalid_configuration"},
		{"admin_init", &native, "admin_init:invalid_configuration"},
		{sensitive, errors.New(sensitive), "client_init:unknown"},
	}
	for _, c := range cases {
		safe := sanitizedInitFailure(c.stage, c.err)
		text := safe.Error()
		if !strings.HasPrefix(text, c.want) {
			t.Fatal("wrong safe classification")
		}
		for _, canary := range []string{"password", "canary", "Bearer", "https://", "private"} {
			if strings.Contains(text, canary) {
				t.Fatal("credential-bearing cause escaped")
			}
		}
		if errors.Unwrap(safe) != nil {
			t.Fatal("raw cause retained")
		}
	}
}

func TestInitFailureJournalIsSanitized(t *testing.T) {
	file, e := os.CreateTemp(t.TempDir(), "journal")
	if e != nil {
		t.Fatal(e)
	}
	defer file.Close()
	safe := recordInitFailure(&Journal{f: file}, "consumer_init", k.NewError(k.ErrInvalidArg, "secret-canary", false))
	if safe == nil {
		t.Fatal("lost failure")
	}
	data, e := os.ReadFile(file.Name())
	if e != nil {
		t.Fatal(e)
	}
	var row map[string]any
	if json.Unmarshal(data, &row) != nil {
		t.Fatal("invalid evidence")
	}
	if row["stage"] != "client_init_failed" || row["category"] != "invalid_configuration" || row["native_code"] != float64(k.ErrInvalidArg) {
		t.Fatal("incomplete diagnostic")
	}
	if strings.Contains(string(data), "canary") {
		t.Fatal("raw cause in journal")
	}
}
