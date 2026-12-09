// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package clickhouseexporter

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ClickHouse/ch-go"
	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/featuregate"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.uber.org/zap/zaptest"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter/internal/metadata"
)

func TestFastLogsBatchRoundTrip(t *testing.T) {
	batch := newFastLogsBatch()

	for iter := range 3 {
		ld := plog.NewLogs()
		rl := ld.ResourceLogs().AppendEmpty()
		rl.SetSchemaUrl("https://opentelemetry.io/schemas/1.24.0")
		rl.Resource().Attributes().PutStr("service.name", fmt.Sprintf("checkout-%d", iter))
		rl.Resource().Attributes().PutStr("k8s.pod.name", "checkout-7d9f8b-abc")
		rl.Resource().Attributes().PutInt("host.cpu.count", 32)

		sl := rl.ScopeLogs().AppendEmpty()
		sl.SetSchemaUrl("https://opentelemetry.io/schemas/scope")
		sl.Scope().SetName("otel.library")
		sl.Scope().SetVersion("1.2.3")

		ts0 := time.Date(2026, 12, 4, 15, 0, 0, 123456789, time.UTC)

		lr0 := sl.LogRecords().AppendEmpty()
		lr0.SetTimestamp(pcommon.NewTimestampFromTime(ts0))
		lr0.SetTraceID([16]byte{0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80})
		lr0.SetSpanID([8]byte{0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x00, 0x11})
		lr0.SetFlags(plog.LogRecordFlags(1))
		lr0.SetSeverityText("ERROR")
		lr0.SetSeverityNumber(plog.SeverityNumberError)
		lr0.Body().SetStr("payment failed")
		lr0.SetEventName("payment.exception")
		for k := range 270 {
			lr0.Attributes().PutStr(fmt.Sprintf("attr_key_%03d", k), fmt.Sprintf("val_%d_%d", iter, k))
		}
		lr0.Attributes().PutBool("flag.bool", true)
		lr0.Attributes().PutDouble("latency.ms", 12.5)

		lr1 := sl.LogRecords().AppendEmpty()
		lr1.SetObservedTimestamp(pcommon.NewTimestampFromTime(ts0.Add(time.Second)))
		lr1.SetSeverityText("INFO")
		lr1.SetSeverityNumber(plog.SeverityNumberInfo)
		lr1.Body().SetEmptyMap().PutStr("status", "ok")

		count := batch.appendLogs(ld, true)
		require.Equal(t, 2, count)

		in := batch.input(true)
		var wire proto.Buffer
		blk := proto.Block{Columns: len(in), Rows: count}
		require.NoError(t, blk.EncodeBlock(&wire, proto.Version, in))

		var (
			decTS       = (&proto.ColDateTime64{}).WithPrecision(proto.PrecisionNano).WithLocation(time.UTC)
			decTraceID  proto.ColStr
			decSpanID   proto.ColStr
			decFlags    proto.ColUInt8
			decSevText  = (&proto.ColStr{}).LowCardinality()
			decSevNum   proto.ColUInt8
			decSvc      = (&proto.ColStr{}).LowCardinality()
			decBody     proto.ColStr
			decResURL   = (&proto.ColStr{}).LowCardinality()
			decResAttrs = proto.NewMap[string, string]((&proto.ColStr{}).LowCardinality(), &proto.ColStr{})
			decScpURL   = (&proto.ColStr{}).LowCardinality()
			decScpName  proto.ColStr
			decScpVer   = (&proto.ColStr{}).LowCardinality()
			decScpAttrs = proto.NewMap[string, string]((&proto.ColStr{}).LowCardinality(), &proto.ColStr{})
			decLogAttrs = proto.NewMap[string, string]((&proto.ColStr{}).LowCardinality(), &proto.ColStr{})
			decEvent    proto.ColStr
		)
		res := proto.Results{
			{Name: "Timestamp", Data: decTS},
			{Name: "TraceId", Data: &decTraceID},
			{Name: "SpanId", Data: &decSpanID},
			{Name: "TraceFlags", Data: &decFlags},
			{Name: "SeverityText", Data: decSevText},
			{Name: "SeverityNumber", Data: &decSevNum},
			{Name: "ServiceName", Data: decSvc},
			{Name: "Body", Data: &decBody},
			{Name: "ResourceSchemaUrl", Data: decResURL},
			{Name: "ResourceAttributes", Data: decResAttrs},
			{Name: "ScopeSchemaUrl", Data: decScpURL},
			{Name: "ScopeName", Data: &decScpName},
			{Name: "ScopeVersion", Data: decScpVer},
			{Name: "ScopeAttributes", Data: decScpAttrs},
			{Name: "LogAttributes", Data: decLogAttrs},
			{Name: "EventName", Data: &decEvent},
		}

		var outBlk proto.Block
		require.NoError(t, outBlk.DecodeBlock(proto.NewReader(bytes.NewReader(wire.Buf)), proto.Version, res))
		require.Equal(t, 2, outBlk.Rows)

		require.Equal(t, ts0, decTS.Row(0))
		require.Equal(t, "0123456789abcdef1020304050607080", decTraceID.Row(0))
		require.Equal(t, "aabbccddeeff0011", decSpanID.Row(0))
		require.Empty(t, decTraceID.Row(1))
		require.Empty(t, decSpanID.Row(1))
		require.Equal(t, "ERROR", decSevText.Row(0))
		require.Equal(t, "INFO", decSevText.Row(1))
		require.Equal(t, fmt.Sprintf("checkout-%d", iter), decSvc.Row(0))
		require.Equal(t, `{"status":"ok"}`, decBody.Row(1))
		require.Equal(t, "payment.exception", decEvent.Row(0))
		require.Empty(t, decEvent.Row(1))

		resMap0 := decResAttrs.Row(0)
		require.Equal(t, "32", resMap0["host.cpu.count"])
		require.Equal(t, "checkout-7d9f8b-abc", resMap0["k8s.pod.name"])
		require.Empty(t, decScpAttrs.Row(0))
		require.Len(t, decLogAttrs.Row(0), 272)
		require.Equal(t, fmt.Sprintf("val_%d_269", iter), decLogAttrs.Row(0)["attr_key_269"])
		require.Equal(t, "true", decLogAttrs.Row(0)["flag.bool"])
		require.Equal(t, "12.5", decLogAttrs.Row(0)["latency.ms"])
		require.Empty(t, decLogAttrs.Row(1))

		batch.reset()
	}
}

func TestDuplicateMapKeyDeduplication(t *testing.T) {
	kvProto := func(k, v string) []byte {
		valMsg := append([]byte{0x0a, byte(len(v))}, []byte(v)...)
		kv := append([]byte{0x0a, byte(len(k))}, []byte(k)...)
		kv = append(kv, 0x12, byte(len(valMsg)))
		kv = append(kv, valMsg...)
		return kv
	}
	wrapField := func(fieldNum byte, payload []byte) []byte {
		tag := (fieldNum << 3) | 2
		return append([]byte{tag, byte(len(payload))}, payload...)
	}

	var lrBytes []byte
	lrBytes = append(lrBytes, wrapField(6, kvProto("k", "v1"))...)
	lrBytes = append(lrBytes, wrapField(6, kvProto("mid", "m"))...)
	lrBytes = append(lrBytes, wrapField(6, kvProto("k", "v2_longer"))...)

	var resBytes []byte
	resBytes = append(resBytes, wrapField(1, kvProto("rk", "a"))...)
	resBytes = append(resBytes, wrapField(1, kvProto("rk", "b"))...)

	exportBytes := wrapField(1, append(wrapField(1, resBytes), wrapField(2, wrapField(2, lrBytes))...))

	parsed := plogotlp.NewExportRequest()
	require.NoError(t, parsed.UnmarshalProto(exportBytes))

	batch := newFastLogsBatch()
	rows := batch.appendLogs(parsed.Logs(), false)
	require.Equal(t, 1, rows)
	require.Equal(t, uint64(1), batch.resourceAttributes.Offsets[0])
	require.Equal(t, uint64(2), batch.logAttributes.Offsets[0])
	require.Equal(t, map[string]string{"rk": "b"}, batch.resourceAttributes.Row(0))
	require.Equal(t, map[string]string{"k": "v2_longer", "mid": "m"}, batch.logAttributes.Row(0))
}

func TestCanonicalLogsSchemaValidation(t *testing.T) {
	makeCanonical := func() map[string]string {
		m := make(map[string]string, 16)
		for _, c := range canonicalBaseLogsColumns {
			m[c.name] = c.typ
		}
		m["EventName"] = "String"
		return m
	}

	t.Run("ClickStack otel_logs with MATERIALIZED and ALIAS columns", func(t *testing.T) {
		cols := makeCanonical()
		cols["__hdx_materialized_k8s.pod.name"] = "LowCardinality(String)"
		cols["LogAttributeItems"] = "Array(String)"
		nonIns := map[string]bool{
			"__hdx_materialized_k8s.pod.name": true,
			"LogAttributeItems":               true,
		}
		require.True(t, isCanonicalLogsSchema(cols, nonIns, true))
	})

	t.Run("ClickStack hyperdx_sessions (no EventName, extra DEFAULT TimestampTime)", func(t *testing.T) {
		cols := makeCanonical()
		delete(cols, "EventName")
		cols["TimestampTime"] = "DateTime"
		require.True(t, isCanonicalLogsSchema(cols, nil, false))
	})

	t.Run("custom ServiceName String triggers fallback", func(t *testing.T) {
		cols := makeCanonical()
		cols["ServiceName"] = "String"
		require.False(t, isCanonicalLogsSchema(cols, nil, true))
	})

	t.Run("custom Timestamp DateTime64(3) or timezone triggers fallback", func(t *testing.T) {
		cols := makeCanonical()
		cols["Timestamp"] = "DateTime64(3)"
		require.False(t, isCanonicalLogsSchema(cols, nil, true))

		cols["Timestamp"] = "DateTime64(9, 'UTC')"
		require.False(t, isCanonicalLogsSchema(cols, nil, true))
	})

	t.Run("Nullable Body triggers fallback", func(t *testing.T) {
		cols := makeCanonical()
		cols["Body"] = "Nullable(String)"
		require.False(t, isCanonicalLogsSchema(cols, nil, true))
	})
}

func TestPoisonPillBatchEviction(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	exp := newLogsExporter(zaptest.NewLogger(t), cfg)

	normal := exp.fast.acquireBatch()
	require.Less(t, normal.allocatedBytes(), maxPooledBatchBytes)
	exp.fast.releaseBatch(normal)
	require.Len(t, exp.fast.batchPool, 1)

	giant := exp.fast.acquireBatch()
	giant.body.Buf = make([]byte, 0, maxPooledBatchBytes+1024)
	require.Greater(t, giant.allocatedBytes(), maxPooledBatchBytes)
	exp.fast.releaseBatch(giant)
	require.Empty(t, exp.fast.batchPool)
}

func TestCompressionSettingsAndFeatureGate(t *testing.T) {
	opt := &clickhouse.Options{
		Protocol: clickhouse.Native,
		Addr:     []string{"127.0.0.1:9000"},
	}
	require.True(t, canUseFastNativePool(opt))
	comp, _, ok := resolveCompression(opt)
	require.True(t, ok)
	require.Equal(t, ch.CompressionDisabled, comp)

	// Multi-host DSN falls back cleanly to clickhouse-go.
	optMulti := &clickhouse.Options{
		Protocol: clickhouse.Native,
		Addr:     []string{"127.0.0.1:9000", "127.0.0.2:9000"},
	}
	require.False(t, canUseFastNativePool(optMulti))

	// HTTP-only compression falls back cleanly.
	optGzip := &clickhouse.Options{
		Protocol:    clickhouse.Native,
		Addr:        []string{"127.0.0.1:9000"},
		Compression: &clickhouse.Compression{Method: clickhouse.CompressionGZIP},
	}
	require.False(t, canUseFastNativePool(optGzip))

	// HTTP protocol falls back cleanly.
	optHTTP := &clickhouse.Options{
		Protocol: clickhouse.HTTP,
		Addr:     []string{"127.0.0.1:8123"},
	}
	require.False(t, canUseFastNativePool(optHTTP))

	// Custom DialContext falls back cleanly.
	optHook := &clickhouse.Options{
		Protocol: clickhouse.Native,
		Addr:     []string{"127.0.0.1:9000"},
		DialContext: func(ctx context.Context, addr string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
		},
	}
	require.False(t, canUseFastNativePool(optHook))

	// CustomSetting vs standard Setting flags.
	settings := convertChSettings(clickhouse.Settings{
		"async_insert": 0,
		"SQL_custom":   clickhouse.CustomSetting{Value: "tenant_a"},
	})
	byKey := map[string]ch.Setting{}
	for _, s := range settings {
		byKey[s.Key] = s
	}
	require.Equal(t, ch.Setting{Key: "async_insert", Value: "0", Important: true}, byKey["async_insert"])
	require.Equal(t, ch.Setting{Key: "SQL_custom", Value: "tenant_a", Custom: true}, byKey["SQL_custom"])

	// renderInsertLogsSQL keeps insertBlockSQL synchronized when EventName toggles.
	cfg := createDefaultConfig().(*Config)
	cfg.Endpoint = "tcp://127.0.0.1:9000"
	cfg.Database = "otel"
	cfg.LogsTableName = "otel_logs"
	exp := newLogsExporter(zaptest.NewLogger(t), cfg)
	exp.schemaFeatures.EventName = true
	require.NoError(t, exp.renderInsertLogsSQL())
	require.Contains(t, exp.fast.meta.Load().blockSQL, "EventName")

	exp.schemaFeatures.EventName = false
	require.NoError(t, exp.renderInsertLogsSQL())
	require.NotContains(t, exp.fast.meta.Load().blockSQL, "EventName")

	// Feature gate toggles cleanly.
	gate := metadata.ExporterClickhouseFastNativeLogsFeatureGate
	require.True(t, gate.IsEnabled())
	require.NoError(t, featuregate.GlobalRegistry().Set(gate.ID(), false))
	t.Cleanup(func() {
		_ = featuregate.GlobalRegistry().Set(gate.ID(), true)
	})
	require.False(t, gate.IsEnabled())
}

func TestLiveClickHouseCompatibilityMatrix(t *testing.T) {
	endpoint := os.Getenv("CLICKHOUSE_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("CLICKHOUSE_TEST_ENDPOINT not set; skipping live ClickHouse integration matrix")
	}
	runLiveClickHouseCompatibilityMatrix(t, endpoint)
}

func runLiveClickHouseCompatibilityMatrix(t *testing.T, endpoint string) {
	ctx := t.Context()

	buildSampleBatch := func() plog.Logs {
		ld := plog.NewLogs()
		rl := ld.ResourceLogs().AppendEmpty()
		rl.SetSchemaUrl("https://opentelemetry.io/schemas/1.24.0")
		rl.Resource().Attributes().PutStr("service.name", "payments-api")
		rl.Resource().Attributes().PutStr("rum.sessionId", "sess-rum-42")
		rl.Resource().Attributes().PutStr("k8s.pod.name", "payments-0")

		sl := rl.ScopeLogs().AppendEmpty()
		sl.SetSchemaUrl("https://opentelemetry.io/schemas/1.7.0")
		sl.Scope().SetName("io.otel.payments")
		sl.Scope().SetVersion("2.1.0")
		sl.Scope().Attributes().PutStr("scope.attr", "v1")

		baseTS := time.Date(2026, 12, 7, 12, 0, 0, 987654321, time.UTC)
		for i := range 25 {
			r := sl.LogRecords().AppendEmpty()
			r.SetTimestamp(pcommon.NewTimestampFromTime(baseTS.Add(time.Duration(i) * time.Millisecond)))
			r.SetTraceID([16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, byte(i)})
			r.SetSpanID([8]byte{1, 2, 3, 4, 5, 6, 7, byte(i)})
			r.SetFlags(plog.LogRecordFlags(1))
			r.SetSeverityText("warn")
			r.SetSeverityNumber(plog.SeverityNumberWarn)
			if i%2 == 0 {
				r.Body().SetStr(fmt.Sprintf("line-%d unicode-✓", i))
			} else {
				r.Body().SetEmptyMap().PutStr("nested", fmt.Sprintf("v-%d", i))
			}
			r.SetEventName("checkout.attempt")
			r.Attributes().PutStr("session.id", "sess-42")
			r.Attributes().PutInt("attempt", int64(i))
		}
		return ld
	}

	// 1. Differential parity: fast ch-go path vs PrepareBatch fallback must store byte-for-byte identical rows.
	cfgFast := createDefaultConfig().(*Config)
	cfgFast.Endpoint = endpoint
	cfgFast.Database = "otel_compat_test"
	cfgFast.LogsTableName = "otel_logs_fast"
	cfgFast.AsyncInsert = false

	expFast := newLogsExporter(zaptest.NewLogger(t), cfgFast)
	require.NoError(t, expFast.start(ctx, nil))
	t.Cleanup(func() { _ = expFast.shutdown(t.Context()) })
	require.NotNil(t, expFast.fast.pool.Load(), "expected fast ch-go pool to be active on canonical table")

	require.NoError(t, featuregate.GlobalRegistry().Set(metadata.ExporterClickhouseFastNativeLogsFeatureGate.ID(), false))
	cfgSlow := createDefaultConfig().(*Config)
	cfgSlow.Endpoint = endpoint
	cfgSlow.Database = "otel_compat_test"
	cfgSlow.LogsTableName = "otel_logs_slow"
	cfgSlow.AsyncInsert = false
	expSlow := newLogsExporter(zaptest.NewLogger(t), cfgSlow)
	require.NoError(t, expSlow.start(ctx, nil))
	t.Cleanup(func() { _ = expSlow.shutdown(t.Context()) })
	require.Nil(t, expSlow.fast.pool.Load(), "expected ch-go pool to be nil when feature gate is disabled")
	require.NoError(t, featuregate.GlobalRegistry().Set(metadata.ExporterClickhouseFastNativeLogsFeatureGate.ID(), true))

	require.NoError(t, expFast.db.Exec(ctx, "TRUNCATE TABLE otel_compat_test.otel_logs_fast"))
	require.NoError(t, expSlow.db.Exec(ctx, "TRUNCATE TABLE otel_compat_test.otel_logs_slow"))

	sample := buildSampleBatch()
	require.NoError(t, expFast.pushLogsData(ctx, sample))
	require.NoError(t, expSlow.pushLogsData(ctx, sample))

	var diffCount uint64
	row := expFast.db.QueryRow(ctx, `
		SELECT count() FROM (
			(SELECT * FROM otel_compat_test.otel_logs_fast EXCEPT SELECT * FROM otel_compat_test.otel_logs_slow)
			UNION ALL
			(SELECT * FROM otel_compat_test.otel_logs_slow EXCEPT SELECT * FROM otel_compat_test.otel_logs_fast)
		)
	`)
	require.NoError(t, row.Scan(&diffCount))
	require.Equal(t, uint64(0), diffCount, "fast ch-go table and PrepareBatch table must be byte-for-byte identical")

	// 2. ClickStack hyperdx_sessions schema (no EventName + extra TimestampTime DEFAULT + MATERIALIZED cols).
	require.NoError(t, expFast.db.Exec(ctx, "DROP TABLE IF EXISTS otel_compat_test.hyperdx_sessions"))
	require.NoError(t, expFast.db.Exec(ctx, `
		CREATE TABLE otel_compat_test.hyperdx_sessions (
			Timestamp DateTime64(9),
			TimestampTime DateTime DEFAULT toDateTime(Timestamp),
			TraceId String,
			SpanId String,
			TraceFlags UInt8,
			SeverityText LowCardinality(String),
			SeverityNumber UInt8,
			ServiceName LowCardinality(String),
			Body String,
			ResourceSchemaUrl LowCardinality(String),
			ResourceAttributes Map(LowCardinality(String), String),
			ScopeSchemaUrl LowCardinality(String),
			ScopeName String,
			ScopeVersion LowCardinality(String),
			ScopeAttributes Map(LowCardinality(String), String),
			LogAttributes Map(LowCardinality(String), String),
			`+"`__hdx_materialized_session.id`"+` String MATERIALIZED LogAttributes['session.id'],
			`+"`__hdx_materialized_rum.sessionId`"+` String MATERIALIZED ResourceAttributes['rum.sessionId']
		) ENGINE = MergeTree ORDER BY (ServiceName, TimestampTime, Timestamp)
	`))

	cfgSess := createDefaultConfig().(*Config)
	cfgSess.Endpoint = endpoint
	cfgSess.Database = "otel_compat_test"
	cfgSess.LogsTableName = "hyperdx_sessions"
	cfgSess.CreateSchema = false
	cfgSess.AsyncInsert = false
	expSess := newLogsExporter(zaptest.NewLogger(t), cfgSess)
	require.NoError(t, expSess.start(ctx, nil))
	t.Cleanup(func() { _ = expSess.shutdown(t.Context()) })
	require.NotNil(t, expSess.fast.pool.Load(), "hyperdx_sessions must use fast ch-go pool")
	require.False(t, expSess.schemaFeatures.EventName)
	require.NoError(t, expSess.pushLogsData(ctx, sample))

	var sessCount uint64
	var matSessionID string
	require.NoError(t, expSess.db.QueryRow(ctx,
		"SELECT count(), any(`__hdx_materialized_session.id`) FROM otel_compat_test.hyperdx_sessions",
	).Scan(&sessCount, &matSessionID))
	require.Equal(t, uint64(25), sessCount)
	require.Equal(t, "sess-42", matSessionID)

	// 3. Custom user schema (ServiceName String, Timestamp DateTime64(3)) falls back to PrepareBatch cleanly.
	require.NoError(t, expFast.db.Exec(ctx, "DROP TABLE IF EXISTS otel_compat_test.custom_logs"))
	require.NoError(t, expFast.db.Exec(ctx, `
		CREATE TABLE otel_compat_test.custom_logs (
			Timestamp DateTime64(3),
			TraceId String,
			SpanId String,
			TraceFlags UInt8,
			SeverityText String,
			SeverityNumber UInt8,
			ServiceName String,
			Body Nullable(String),
			ResourceSchemaUrl String,
			ResourceAttributes Map(String, String),
			ScopeSchemaUrl String,
			ScopeName String,
			ScopeVersion String,
			ScopeAttributes Map(String, String),
			LogAttributes Map(String, String),
			TenantId String DEFAULT 'default-tenant'
		) ENGINE = MergeTree ORDER BY (ServiceName, Timestamp)
	`))
	cfgCustom := createDefaultConfig().(*Config)
	cfgCustom.Endpoint = endpoint
	cfgCustom.Database = "otel_compat_test"
	cfgCustom.LogsTableName = "custom_logs"
	cfgCustom.CreateSchema = false
	cfgCustom.AsyncInsert = false
	expCustom := newLogsExporter(zaptest.NewLogger(t), cfgCustom)
	require.NoError(t, expCustom.start(ctx, nil))
	t.Cleanup(func() { _ = expCustom.shutdown(t.Context()) })
	require.Nil(t, expCustom.fast.pool.Load(), "custom schema must fall back to PrepareBatch")
	require.NoError(t, expCustom.pushLogsData(ctx, sample))

	var customCount uint64
	require.NoError(t, expCustom.db.QueryRow(ctx, "SELECT count() FROM otel_compat_test.custom_logs").Scan(&customCount))
	require.Equal(t, uint64(25), customCount)

	// 4. Lazy boot recovery: start exporter while ClickHouse TCP port is closed, then open and push concurrently.
	optParsed, err := clickhouse.ParseDSN(endpoint)
	require.NoError(t, err)
	realAddr := optParsed.Addr[0]

	proxyLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	proxyAddr := proxyLn.Addr().String()

	var (
		allowProxy atomic.Bool
		proxyConns sync.Map
		proxyWg    sync.WaitGroup
	)
	t.Cleanup(func() {
		_ = proxyLn.Close()
		proxyConns.Range(func(k, _ any) bool {
			_ = k.(net.Conn).Close()
			return true
		})
		proxyWg.Wait()
	})

	proxyWg.Go(func() {
		for {
			clientConn, acceptErr := proxyLn.Accept()
			if acceptErr != nil {
				return
			}
			if !allowProxy.Load() {
				_ = clientConn.Close()
				continue
			}
			proxyWg.Add(1)
			go func(c net.Conn) {
				defer proxyWg.Done()
				proxyConns.Store(c, struct{}{})
				defer func() {
					proxyConns.Delete(c)
					_ = c.Close()
				}()
				upstream, dialErr := net.DialTimeout("tcp", realAddr, 2*time.Second)
				if dialErr != nil {
					return
				}
				proxyConns.Store(upstream, struct{}{})
				defer func() {
					proxyConns.Delete(upstream)
					_ = upstream.Close()
				}()
				var copyWg sync.WaitGroup
				copyWg.Go(func() {
					_, _ = io.Copy(upstream, c)
					_ = upstream.Close()
				})
				_, _ = io.Copy(c, upstream)
				_ = c.Close()
				copyWg.Wait()
			}(clientConn)
		}
	})

	cfgLazy := createDefaultConfig().(*Config)
	cfgLazy.Endpoint = fmt.Sprintf("tcp://%s?dial_timeout=500ms", proxyAddr)
	cfgLazy.Database = "otel_compat_test"
	cfgLazy.LogsTableName = "otel_logs_fast"
	cfgLazy.CreateSchema = false
	cfgLazy.AsyncInsert = false

	expLazy := newLogsExporter(zaptest.NewLogger(t), cfgLazy)
	require.NoError(t, expLazy.start(ctx, nil))
	t.Cleanup(func() { _ = expLazy.shutdown(t.Context()) })
	require.False(t, expLazy.fast.ready.Load())
	require.Nil(t, expLazy.fast.pool.Load())

	allowProxy.Store(true)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			assert.NoError(t, expLazy.pushLogsData(ctx, sample))
		})
	}
	wg.Wait()
	require.True(t, expLazy.fast.ready.Load())
	require.NotNil(t, expLazy.fast.pool.Load(), "lazy recovery must activate fast ch-go pool once ClickHouse comes up")
	require.True(t, expLazy.schemaFeatures.EventName, "lazy recovery must detect EventName=true")

	// 5a. Simulate a sudden ClickHouse restart / TCP FIN across ALL pooled connections (<5s idle):
	// must drain dead sockets before sendInput and succeed on a fresh socket with 0 drops & 0 duplicates.
	var countBeforeRestart uint64
	require.NoError(t, expFast.db.QueryRow(ctx, "SELECT count() FROM otel_compat_test.otel_logs_fast").Scan(&countBeforeRestart))

	proxyConns.Range(func(k, _ any) bool {
		_ = k.(net.Conn).Close()
		return true
	})
	require.NoError(t, expLazy.pushLogsData(ctx, sample), "must recover transparently when all pooled sockets are closed before sendInput")

	var countAfterRestart uint64
	require.NoError(t, expFast.db.QueryRow(ctx, "SELECT count() FROM otel_compat_test.otel_logs_fast").Scan(&countAfterRestart))
	require.Equal(t, countBeforeRestart+25, countAfterRestart, "exact 1x insert with zero duplicates after socket reset")

	// 5b. Simulate >5s idle quiet period followed by dead NLB/NAT socket:
	// pre-insert Ping must evict the dead socket and redial cleanly.
	expLazy.fast.lastActiveNano.Store(time.Now().Add(-10 * time.Second).UnixNano())
	proxyConns.Range(func(k, _ any) bool {
		_ = k.(net.Conn).Close()
		return true
	})
	require.NoError(t, expLazy.pushLogsData(ctx, sample), "idle Ping check must evict dead socket and redial")

	var countAfterIdleDrop uint64
	require.NoError(t, expFast.db.QueryRow(ctx, "SELECT count() FROM otel_compat_test.otel_logs_fast").Scan(&countAfterIdleDrop))
	require.Equal(t, countAfterRestart+25, countAfterIdleDrop, "exact 1x insert after idle socket eviction")
}

func TestFastLogsHighCardinalityKeySpikeMapShrink(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	f := newFastNativeLogs(zaptest.NewLogger(t), cfg)

	batch := f.acquireBatch()
	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	sl := rl.ScopeLogs().AppendEmpty()
	lr := sl.LogRecords().AppendEmpty()
	lr.Body().SetStr("uuid key spike")
	for i := range maxRetainedDictKeys + 2000 {
		lr.Attributes().PutStr(fmt.Sprintf("req_%06d", i), "1")
	}

	require.Equal(t, 1, batch.appendLogs(ld, true))
	require.Greater(t, len(batch.logAttrKeys.index), maxRetainedDictKeys)
	require.Greater(t, cap(batch.logAttrKeys.dict.Buf), 32000)

	// Releasing a batch under 64 MiB keeps the batch pooled, while reset() shrinks
	// oversized dictionary maps + buffers back to compact defaults.
	f.releaseBatch(batch)
	reused := f.acquireBatch()
	require.Same(t, batch, reused)
	require.Len(t, reused.logAttrKeys.index, 1, "dictionary map must reset to empty sentinel entry")
	require.Less(t, cap(reused.logAttrKeys.dict.Buf), 1024, "oversized dictionary buffer must be reclaimed")
	f.releaseBatch(reused)
}

func BenchmarkFastLogsBatch50k(b *testing.B) {
	ld := plog.NewLogs()
	for rIdx := range 50 {
		rl := ld.ResourceLogs().AppendEmpty()
		rl.SetSchemaUrl("https://opentelemetry.io/schemas/1.24.0")
		resAttrs := rl.Resource().Attributes()
		resAttrs.PutStr("service.name", fmt.Sprintf("svc-%d", rIdx%10))
		for a := range 15 {
			resAttrs.PutStr(fmt.Sprintf("res.attr.%d", a), fmt.Sprintf("res-val-%d-%d", rIdx, a))
		}
		sl := rl.ScopeLogs().AppendEmpty()
		sl.Scope().SetName("otel.scope")
		sl.Scope().SetVersion("1.0.0")
		for k := range 1000 {
			lr := sl.LogRecords().AppendEmpty()
			lr.SetTimestamp(1758585600000000000)
			lr.SetTraceID([16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
			lr.SetSpanID([8]byte{1, 2, 3, 4, 5, 6, 7, 8})
			lr.SetSeverityText("info")
			lr.SetSeverityNumber(plog.SeverityNumberInfo)
			lr.Body().SetStr("2026-12-07T12:00:00Z INFO request completed status=200 path=/api/v1/checkout")
			for la := range 6 {
				lr.Attributes().PutStr(fmt.Sprintf("log.attr.%d", la), fmt.Sprintf("val-%d", k%32))
			}
		}
	}

	batch := newFastLogsBatch()
	_ = batch.appendLogs(ld, true)
	for _, col := range batch.input(true) {
		if prep, ok := col.Data.(proto.Preparable); ok {
			_ = prep.Prepare()
		}
	}
	batch.reset()

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		n := batch.appendLogs(ld, true)
		if n != 50000 {
			b.Fatalf("unexpected count %d", n)
		}
		for _, col := range batch.input(true) {
			if prep, ok := col.Data.(proto.Preparable); ok {
				if err := prep.Prepare(); err != nil {
					b.Fatal(err)
				}
			}
		}
		batch.reset()
	}
}
