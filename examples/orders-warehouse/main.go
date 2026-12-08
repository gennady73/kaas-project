// Offline candidate. No initialization opens sockets; execution requires two gates.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"

	k "github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/hamba/avro/v2"
)

// Configuration contains references only. Token/password values never belong here.
type Config struct {
	ExecutionEnabled bool   `json:"execution_enabled"`
	Authority        string `json:"authority"`
	RunID            string `json:"run_id"`
	Tenant           string `json:"tenant"`
	Bootstrap        string `json:"bootstrap"`
	Topic            string `json:"topic"`
	Group            string `json:"group"`
	Producer         string `json:"producer"`
	Consumer         string `json:"consumer"`
	KafkaCA          string `json:"kafka_ca_file"`
	ProducerPassword string `json:"producer_password_file"`
	ConsumerPassword string `json:"consumer_password_file"`
	Registry         string `json:"registry_api"`
	RegistryCA       string `json:"registry_ca_file"`
	OrdersToken      string `json:"orders_registry_token_file"`
	WarehouseToken   string `json:"warehouse_registry_token_file"`
	Schema           Ref    `json:"schema"`
	Baseline         *int64 `json:"baseline_end_offset"`
	Committed        *int64 `json:"baseline_committed_offset"`
	ReadinessUTC     string `json:"readiness_utc"`
	Exclusive        bool   `json:"exclusive_topic_and_group_approved"`
	StateDir         string `json:"state_dir"`
}

type Ref struct {
	Group    string `json:"group"`
	Artifact string `json:"artifact"`
	Version  string `json:"version"`
	SHA256   string `json:"canonical_schema_sha256"`
}

type Order struct {
	EventID    string `avro:"eventId" json:"eventId"`
	OrderID    string `avro:"orderId" json:"orderId"`
	OccurredAt string `avro:"occurredAt" json:"occurredAt"`
}

// Explicit application envelope, NOT Apicurio/Confluent native wire framing.
// []byte encodes as base64 in JSON; payload itself is Avro binary.
type Envelope struct {
	Format  string `json:"format"`
	Schema  Ref    `json:"schema"`
	Payload []byte `json:"payload"`
}

type Journal struct{ f *os.File }

func (j *Journal) event(kind string, fields map[string]any) error {
	if fields == nil {
		fields = map[string]any{}
	}
	fields["stage"] = kind
	fields["utc"] = time.Now().UTC().Format(time.RFC3339Nano)
	b, err := json.Marshal(fields)
	if err != nil {
		return errors.New("evidence_encode")
	}
	if _, err = j.f.Write(append(b, '\n')); err != nil {
		return errors.New("evidence_write")
	}
	if j.f.Sync() != nil {
		return errors.New("evidence_sync")
	}
	return nil
}

func secret(path string) (string, error) {
	f, e := os.Open(path)
	if e != nil {
		return "", errors.New("credential_unavailable")
	}
	defer f.Close()
	b, e := io.ReadAll(io.LimitReader(f, 16385))
	if e != nil || len(b) == 0 || len(b) > 16384 {
		return "", errors.New("credential_size")
	}
	s := strings.TrimRight(string(b), "\r\n")
	if s == "" || strings.ContainsAny(s, "\r\n") {
		return "", errors.New("credential_format")
	}
	return s, nil
}

func canonicalHash(b []byte) (string, error) {
	var v any
	if json.Unmarshal(b, &v) != nil {
		return "", errors.New("schema_json")
	}
	b, e := json.Marshal(v)
	if e != nil {
		return "", errors.New("schema_canonical")
	}
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:]), nil
}

func fetchSchema(ctx context.Context, c Config, tokenPath string) (avro.Schema, error) {
	token, e := secret(tokenPath)
	if e != nil {
		return nil, e
	}
	// Trust only the CA in registry_ca_file (the cluster's service CA), not the system roots.
	pool := x509.NewCertPool()
	caPEM, e := os.ReadFile(c.RegistryCA)
	if e != nil || !pool.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("registry_ca")
	}
	transport := &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	r := c.Schema
	u := strings.TrimSuffix(c.Registry, "/") + "/groups/" + url.PathEscape(r.Group) + "/artifacts/" + url.PathEscape(r.Artifact) + "/versions/" + url.PathEscape(r.Version) + "/content"
	req, e := http.NewRequestWithContext(ctx, "GET", u, nil)
	if e != nil {
		return nil, errors.New("registry_request")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, e := client.Do(req)
	if e != nil {
		return nil, errors.New("registry_transport")
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("registry_http_%d", resp.StatusCode)
	}
	b, e := io.ReadAll(io.LimitReader(resp.Body, 65537))
	if e != nil || len(b) > 65536 {
		return nil, errors.New("schema_response_limit")
	}
	h, e := canonicalHash(b)
	if e != nil || h != r.SHA256 {
		return nil, errors.New("schema_pin_mismatch")
	}
	s, e := avro.Parse(string(b))
	if e != nil {
		return nil, errors.New("schema_avro")
	}
	return s, nil
}

func clientConfig(c Config, producer bool) (k.ConfigMap, error) {
	user, path := c.Consumer, c.ConsumerPassword
	if producer {
		user, path = c.Producer, c.ProducerPassword
	}
	pw, e := secret(path)
	if e != nil {
		return nil, e
	}
	m := k.ConfigMap{"bootstrap.servers": c.Bootstrap, "security.protocol": "SASL_SSL", "sasl.mechanism": "SCRAM-SHA-512", "sasl.username": user, "sasl.password": pw, "ssl.ca.location": c.KafkaCA, "ssl.endpoint.identification.algorithm": "https", "enable.ssl.certificate.verification": true, "allow.auto.create.topics": false, "socket.timeout.ms": 5000, "socket.connection.setup.timeout.ms": 5000, "log_level": 0, "client.id": "orders-warehouse-" + c.RunID}
	if producer {
		m["acks"] = "all"
		m["enable.idempotence"] = false
		m["message.send.max.retries"] = 0
		m["message.timeout.ms"] = 10000
		m["compression.codec"] = "none"
		m["message.max.bytes"] = 65536
	} else {
		m["group.id"] = c.Group
		m["enable.auto.commit"] = false
		m["enable.auto.offset.store"] = false
		m["auto.offset.reset"] = "error"
		m["session.timeout.ms"] = 6000
		m["message.max.bytes"] = consumerMessageMaxBytes
		m["fetch.message.max.bytes"] = consumerFetchMaxBytes
		m["fetch.max.bytes"] = consumerFetchMaxBytes
	}
	return m, nil
}

func emptyGroup(ctx context.Context, a *k.AdminClient, group string) error {
	r, e := a.DescribeConsumerGroups(ctx, []string{group}, k.SetAdminRequestTimeout(5*time.Second))
	if e != nil || len(r.ConsumerGroupDescriptions) != 1 {
		return errors.New("group_description_unavailable")
	}
	g := r.ConsumerGroupDescriptions[0]
	if g.Error.Code() != k.ErrNoError || g.GroupID != group || len(g.Members) != 0 || g.State != k.ConsumerGroupStateEmpty {
		return errors.New("group_not_verified_empty")
	}
	return nil
}

func offset(c *k.Consumer, topic string) (int64, error) {
	r, e := c.Committed([]k.TopicPartition{{Topic: &topic, Partition: 0}}, 5000)
	if e != nil || len(r) != 1 || r[0].Error != nil || r[0].Topic == nil || *r[0].Topic != topic || r[0].Partition != 0 {
		return 0, errors.New("offset_query")
	}
	return int64(r[0].Offset), nil
}

func durableFile(path string, b []byte) error {
	f, e := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if e != nil {
		return errors.New("receipt_create")
	}
	_, e = f.Write(b)
	if e == nil {
		e = f.Sync()
	}
	ce := f.Close()
	if e != nil || ce != nil {
		return errors.New("receipt_sync")
	}
	d, e := os.Open(filepath.Dir(path))
	if e != nil {
		return errors.New("receipt_directory")
	}
	defer d.Close()
	if d.Sync() != nil {
		return errors.New("directory_sync")
	}
	return nil
}

func syncDirectory(path string) error {
	d, e := os.Open(path)
	if e != nil {
		return errors.New("evidence_directory")
	}
	defer d.Close()
	if d.Sync() != nil {
		return errors.New("evidence_directory_sync")
	}
	return nil
}

func validate(c Config) error {
	if !c.ExecutionEnabled || c.Authority == "" {
		return errors.New("execution_disabled")
	}
	if !regexp.MustCompile(`^[a-z0-9-]{8,64}$`).MatchString(c.RunID) {
		return errors.New("run_id_required")
	}
	if c.Tenant != "a" && c.Tenant != "b" {
		return errors.New("tenant_allowlist")
	}
	prefix := "kaas-sbx-" + c.Tenant
	if c.Topic != prefix+"-events" || c.Group != prefix+"-events-group" || c.Producer != prefix+"-producer" || c.Consumer != prefix+"-consumer" {
		return errors.New("tenant_contract")
	}
	if c.Bootstrap != "kaas-dev-kafka-bootstrap.kaas-kafka.svc:9093" {
		return errors.New("internal_sandbox_endpoint_required")
	}
	u, e := url.Parse(c.Registry)
	if e != nil || u.Scheme != "https" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Host != "kaas-c5-registry-app-tls.kaas-c5-registry.svc:8443" || u.Path != "/apis/registry/v3" {
		return errors.New("registry_endpoint_allowlist")
	}
	if c.RegistryCA == "" {
		return errors.New("registry_ca_required")
	}
	if c.Schema.Group != "orders-warehouse-sandbox" || c.Schema.Artifact != "order-created" || c.Schema.Version != "1" || len(c.Schema.SHA256) != 64 {
		return errors.New("schema_reference")
	}
	if _, e := hex.DecodeString(c.Schema.SHA256); e != nil {
		return errors.New("schema_hash")
	}
	if c.Baseline == nil || c.Committed == nil || *c.Baseline < 0 || !c.Exclusive {
		return errors.New("fresh_exclusive_baseline_required")
	}
	if *c.Committed != *c.Baseline && !(*c.Baseline == 0 && *c.Committed == int64(k.OffsetInvalid)) {
		return errors.New("existing_unprocessed_backlog")
	}
	t, e := time.Parse(time.RFC3339, c.ReadinessUTC)
	age := time.Since(t)
	if e != nil || age < 0 || age > 2*time.Minute {
		return errors.New("readiness_expired")
	}
	if !filepath.IsAbs(c.StateDir) {
		return errors.New("absolute_persistent_state_path_required")
	}
	return nil
}

func journey(ctx context.Context, c Config) error {
	if e := validate(c); e != nil {
		return e
	}
	// New run directory is never reused or silently overwritten.
	dir := filepath.Join(c.StateDir, c.RunID)
	if e := os.Mkdir(dir, 0700); e != nil {
		return errors.New("new_run_directory_required")
	}
	f, e := os.OpenFile(filepath.Join(dir, "journey.jsonl"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if e != nil {
		return errors.New("journal_create")
	}
	defer f.Close()
	j := &Journal{f: f}
	if e = j.event("started", map[string]any{"run_id": c.RunID, "tenant": c.Tenant, "topic": c.Topic, "schema": c.Schema}); e != nil {
		return e
	}
	if e = syncDirectory(dir); e != nil {
		return e
	}
	if e = syncDirectory(c.StateDir); e != nil {
		return e
	}
	// Two independent Registry GETs with separately supplied reader-capable tokens.
	oschema, e := fetchSchema(ctx, c, c.OrdersToken)
	if e != nil {
		return e
	}
	wschema, e := fetchSchema(ctx, c, c.WarehouseToken)
	if e != nil {
		return e
	}
	if e = j.event("schemas_resolved", map[string]any{"sha256": c.Schema.SHA256, "resolutions": 2}); e != nil {
		return e
	}
	cc, e := clientConfig(c, false)
	if e != nil {
		return e
	}
	consumer, e := k.NewConsumer(&cc)
	if e != nil {
		return recordInitFailure(j, "consumer_init", e)
	}
	defer consumer.Close()
	admin, e := k.NewAdminClientFromConsumer(consumer)
	if e != nil {
		return recordInitFailure(j, "admin_init", e)
	}
	defer admin.Close()
	if e = emptyGroup(ctx, admin, c.Group); e != nil {
		return e
	}
	meta, e := consumer.GetMetadata(&c.Topic, false, 5000)
	if e != nil || meta == nil {
		return errors.New("topic_metadata")
	}
	tm, ok := meta.Topics[c.Topic]
	if !ok || tm.Error.Code() != k.ErrNoError || len(tm.Partitions) != 1 || tm.Partitions[0].ID != 0 || tm.Partitions[0].Error.Code() != k.ErrNoError {
		return errors.New("one_partition_contract")
	}
	_, high, e := consumer.QueryWatermarkOffsets(c.Topic, 0, 5000)
	if e != nil || high != *c.Baseline {
		return errors.New("baseline_end_changed")
	}
	committed, e := offset(consumer, c.Topic)
	if e != nil || committed != *c.Committed {
		return errors.New("baseline_commit_changed")
	}
	if e = consumer.Assign([]k.TopicPartition{{Topic: &c.Topic, Partition: 0, Offset: k.Offset(high)}}); e != nil {
		return errors.New("assign")
	}
	pc, e := clientConfig(c, true)
	if e != nil {
		return e
	}
	producer, e := k.NewProducer(&pc)
	if e != nil {
		return recordInitFailure(j, "producer_init", e)
	}
	defer producer.Close()
	var total int
	for seq := 0; seq < 4; seq++ {
		if ctx.Err() != nil {
			return errors.New("deadline_or_stop")
		}
		want := Order{EventID: fmt.Sprintf("%s-%d", c.RunID, seq), OrderID: fmt.Sprintf("DEMO-%s-%s-%d", c.Tenant, c.RunID, seq), OccurredAt: time.Now().UTC().Format(time.RFC3339)}
		payload, e := avro.Marshal(oschema, want)
		if e != nil {
			return errors.New("serialize")
		}
		wire, e := json.Marshal(Envelope{Format: "kaas-avro-envelope-v1", Schema: c.Schema, Payload: payload})
		if e != nil {
			return errors.New("envelope_encode")
		}
		total += len(wire)
		if len(wire) > 4096 || total > 16384 {
			return errors.New("traffic_budget")
		}
		sha := sha256.Sum256(wire)
		fields := map[string]any{"event_id": want.EventID, "wire_bytes": len(wire), "wire_sha256": hex.EncodeToString(sha[:])}
		if e = j.event("publish_intent", fields); e != nil {
			return e
		}
		delivery := make(chan k.Event, 1)
		if producer.Produce(&k.Message{TopicPartition: k.TopicPartition{Topic: &c.Topic, Partition: 0}, Key: []byte(want.EventID), Value: wire}, delivery) != nil {
			return errors.New("produce_not_enqueued")
		}
		select {
		case ev := <-delivery:
			msg, ok := ev.(*k.Message)
			if !ok || msg.TopicPartition.Error != nil {
				return errors.New("delivery_failed_or_uncertain_no_retry")
			}
			if msg.TopicPartition.Offset != k.Offset(high+int64(seq)) {
				return errors.New("unexpected_delivery_offset")
			}
			fields["offset"] = int64(msg.TopicPartition.Offset)
			if e = j.event("broker_ack", fields); e != nil {
				return e
			}
		case <-ctx.Done():
			return errors.New("delivery_unknown_no_retry")
		case <-time.After(12 * time.Second):
			return errors.New("delivery_unknown_no_retry")
		}
		msg, e := consumer.ReadMessage(10 * time.Second)
		if e != nil {
			return errors.New("consume_failed_or_timeout")
		}
		if msg.TopicPartition.Error != nil || msg.TopicPartition.Topic == nil || *msg.TopicPartition.Topic != c.Topic || msg.TopicPartition.Partition != 0 || msg.TopicPartition.Offset != k.Offset(high+int64(seq)) || !bytes.Equal(msg.Key, []byte(want.EventID)) || !bytes.Equal(msg.Value, wire) {
			return errors.New("foreign_or_corrupt_record_no_commit")
		}
		var env Envelope
		if json.Unmarshal(msg.Value, &env) != nil || env.Format != "kaas-avro-envelope-v1" || env.Schema != c.Schema {
			return errors.New("envelope_contract_no_commit")
		}
		var got Order
		if avro.Unmarshal(wschema, env.Payload, &got) != nil || got != want {
			return errors.New("decode_or_business_validation_no_commit")
		}
		// Illustrative Warehouse effect: durable, exclusive per-event receipt, NOT a business DB transaction.
		receipt, _ := json.Marshal(map[string]any{"event": got, "topic": c.Topic, "partition": 0, "offset": int64(msg.TopicPartition.Offset), "schema": env.Schema, "wire_sha256": fields["wire_sha256"]})
		if e = durableFile(filepath.Join(dir, want.EventID+".warehouse.json"), receipt); e != nil {
			return e
		}
		if e = j.event("warehouse_stored", fields); e != nil {
			return e
		}
		next := msg.TopicPartition
		next.Offset++
		if e = j.event("commit_intent", map[string]any{"event_id": want.EventID, "next_offset": int64(next.Offset)}); e != nil {
			return e
		}
		result, e := consumer.CommitOffsets([]k.TopicPartition{next})
		if e != nil || len(result) != 1 || result[0].Error != nil || result[0].Topic == nil || *result[0].Topic != c.Topic || result[0].Partition != 0 || result[0].Offset != next.Offset {
			return errors.New("commit_uncertain_reconcile_no_retry")
		}
		if e = j.event("offset_committed", map[string]any{"event_id": want.EventID, "next_offset": int64(next.Offset)}); e != nil {
			return e
		}
	}
	end, e := offset(consumer, c.Topic)
	if e != nil || end != high+4 {
		return errors.New("final_commit_mismatch")
	}
	_, finalHigh, e := consumer.QueryWatermarkOffsets(c.Topic, 0, 5000)
	if e != nil || finalHigh != end {
		return errors.New("final_end_mismatch")
	}
	if e = emptyGroup(ctx, admin, c.Group); e != nil {
		return e
	}
	if ctx.Err() != nil {
		return errors.New("deadline_or_stop_reconcile_required")
	}
	return j.event("journey_reconciled", map[string]any{"records": 4, "wire_bytes": total, "start_offset": high, "committed_offset": end, "missing": 0, "note": "scoped demonstration; not production exactly-once qualification"})
}

func main() {
	path := flag.String("config", "sandbox-a.disabled.json", "reference-only configuration")
	execute := flag.Bool("execute", false, "requires separate owner authorization and enabled configuration")
	flag.Parse()
	if !*execute {
		fmt.Fprintln(os.Stderr, "DISABLED: no clients created; separate execution authorization required")
		os.Exit(2)
	}
	f, e := os.Open(*path)
	if e != nil {
		fmt.Fprintln(os.Stderr, "STOP config_unavailable")
		os.Exit(2)
	}
	var c Config
	dec := json.NewDecoder(io.LimitReader(f, 65537))
	dec.DisallowUnknownFields()
	e = dec.Decode(&c)
	var extra any
	if e == nil && dec.Decode(&extra) != io.EOF {
		e = errors.New("trailing_config")
	}
	f.Close()
	if e != nil {
		fmt.Fprintln(os.Stderr, "STOP config_invalid")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 240*time.Second)
	defer cancel()
	// Hard process containment covers blocked native close/storage calls; it is not a clean-shutdown promise.
	timer := time.AfterFunc(285*time.Second, func() { fmt.Fprintln(os.Stderr, "STOP hard_deadline_reconciliation_required"); os.Exit(124) })
	defer timer.Stop()
	if e = journey(ctx, c); e != nil {
		fmt.Fprintln(os.Stderr, "STOP", e.Error())
		os.Exit(1)
	}
	fmt.Println("Journey reconciled; preserve journal and Warehouse receipts for review.")
}
