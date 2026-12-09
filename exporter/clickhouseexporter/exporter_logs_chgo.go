// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package clickhouseexporter // import "github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter"

import (
	"cmp"
	"context"
	"encoding/hex"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ClickHouse/ch-go"
	"github.com/ClickHouse/ch-go/chpool"
	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter/internal"
	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter/internal/metadata"
)

// maxPooledBatchBytes bounds the backing slice capacity retained in batchPool
// so an anomalous multi-hundred-MB burst batch is reclaimed by GC rather than held forever.
const (
	maxPooledBatchBytes  = 64 << 20 // 64 MiB per consumer slot
	maxRetainedDictKeys  = 4096     // shrink Go map buckets after high-cardinality key spikes (e.g. UUID keys)
	maxPoolConnIdleTime  = 4 * time.Minute
	poolHealthCheckEvery = 30 * time.Second
	idlePingThreshold    = 5 * time.Second
	idlePingTimeout      = 3 * time.Second
)

// canonicalBaseLogsColumns lists the 15 base columns inserted by sqltemplates/logs_insert.sql
// and their exact ClickHouse types encoded by fastLogsBatch.
var canonicalBaseLogsColumns = []struct {
	name string
	typ  string
}{
	{name: "Timestamp", typ: "DateTime64(9)"},
	{name: "TraceId", typ: "String"},
	{name: "SpanId", typ: "String"},
	{name: "TraceFlags", typ: "UInt8"},
	{name: "SeverityText", typ: "LowCardinality(String)"},
	{name: "SeverityNumber", typ: "UInt8"},
	{name: "ServiceName", typ: "LowCardinality(String)"},
	{name: "Body", typ: "String"},
	{name: "ResourceSchemaUrl", typ: "LowCardinality(String)"},
	{name: "ResourceAttributes", typ: "Map(LowCardinality(String), String)"},
	{name: "ScopeSchemaUrl", typ: "LowCardinality(String)"},
	{name: "ScopeName", typ: "String"},
	{name: "ScopeVersion", typ: "LowCardinality(String)"},
	{name: "ScopeAttributes", typ: "Map(LowCardinality(String), String)"},
	{name: "LogAttributes", typ: "Map(LowCardinality(String), String)"},
}

type insertMeta struct {
	blockSQL     string
	hasEventName bool
}

// fastNativeLogs encapsulates the optional pooled ch-go/proto fast path so exporter_logs.go
// keeps its original PrepareBatch implementation untouched as an automatic fallback.
type fastNativeLogs struct {
	logger    *zap.Logger
	cfg       *Config
	nativeOpt *clickhouse.Options

	mu             sync.Mutex
	ready          atomic.Bool
	pool           atomic.Pointer[chpool.Pool]
	meta           atomic.Pointer[insertMeta]
	lastActiveNano atomic.Int64
	batchPool      chan *fastLogsBatch
}

func newFastNativeLogs(logger *zap.Logger, cfg *Config) *fastNativeLogs {
	poolCap := 64
	if q := cfg.QueueSettings.Get(); q != nil && q.NumConsumers > poolCap {
		poolCap = q.NumConsumers
	}
	return &fastNativeLogs{
		logger:    logger,
		cfg:       cfg,
		batchPool: make(chan *fastLogsBatch, poolCap),
	}
}

func (f *fastNativeLogs) captureOptions(opt *clickhouse.Options) {
	if opt == nil {
		return
	}
	cp := *opt
	f.nativeOpt = &cp
	if canUseFastNativePool(&cp) && metadata.ExporterClickhouseFastNativeLogsFeatureGate.IsEnabled() {
		opt.MaxIdleConns = 1
	}
}

func (f *fastNativeLogs) syncInsertSQL(insertSQL string, hasEventName bool) {
	f.meta.Store(&insertMeta{
		blockSQL:     extractInsertHeaderSQL(insertSQL),
		hasEventName: hasEventName,
	})
}

func (f *fastNativeLogs) initFromStart(ctx context.Context, e *logsExporter, schemaReady bool) {
	if !schemaReady {
		// ClickHouse was unreachable during start() (e.g. create_schema=false while DB boots);
		// leave f.ready=false so tryPush retries schema validation and pool setup lazily.
		return
	}
	_ = f.ensureReady(ctx, e, false)
}

func (f *fastNativeLogs) ensureReady(ctx context.Context, e *logsExporter, needRedetect bool) error {
	if f.ready.Load() {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.ready.Load() {
		return nil
	}

	if !metadata.ExporterClickhouseFastNativeLogsFeatureGate.IsEnabled() || !canUseFastNativePool(f.nativeOpt) {
		f.ready.Store(true)
		return nil
	}

	colTypes, nonInsertable, err := describeTableColumns(ctx, e.db, f.cfg.database(), f.cfg.LogsTableName)
	if err != nil {
		return err
	}

	if needRedetect {
		_, hasEvent := colTypes[logsColumnEventName]
		if nonInsertable[logsColumnEventName] {
			hasEvent = false
		}
		e.schemaFeatures.EventName = hasEvent
		if renderErr := e.renderInsertLogsSQL(); renderErr != nil {
			return renderErr
		}
	}

	m := f.meta.Load()
	hasEventName := m != nil && m.hasEventName
	if !isCanonicalLogsSchema(colTypes, nonInsertable, hasEventName) {
		f.logger.Info("logs table uses custom column types, falling back to clickhouse-go PrepareBatch",
			zap.String("database", f.cfg.database()),
			zap.String("table", f.cfg.LogsTableName))
		f.ready.Store(true)
		return nil
	}

	chPool, poolErr := buildChPool(ctx, f.nativeOpt, f.cfg.database(), f.cfg.collectorVersion)
	if poolErr != nil {
		f.logger.Warn("failed to initialize pooled ch-go logs client, falling back to clickhouse-go", zap.Error(poolErr))
	} else if chPool != nil {
		f.pool.Store(chPool)
		f.logger.Info("initialized pooled ch-go columnar logs exporter",
			zap.String("database", f.cfg.database()),
			zap.String("table", f.cfg.LogsTableName),
			zap.Bool("event_name", hasEventName))
	}

	f.ready.Store(true)
	return nil
}

func (f *fastNativeLogs) close() {
	if f == nil {
		return
	}
	f.mu.Lock()
	pool := f.pool.Swap(nil)
	f.mu.Unlock()
	if pool != nil {
		pool.Close()
	}
}

func (f *fastNativeLogs) tryPush(ctx context.Context, e *logsExporter, ld plog.Logs) (bool, error) {
	if f == nil {
		return false, nil
	}
	if !f.ready.Load() {
		if err := f.ensureReady(ctx, e, true); err != nil {
			f.logger.Debug("lazy schema detection failed, falling back to PrepareBatch", zap.Error(err))
			return false, nil
		}
	}

	pool := f.pool.Load()
	m := f.meta.Load()
	if pool == nil || m == nil {
		return false, nil
	}
	blockSQL := m.blockSQL
	hasEventName := m.hasEventName

	if ld.LogRecordCount() == 0 {
		return true, nil
	}

	processStart := time.Now()
	batch := f.acquireBatch()
	defer f.releaseBatch(batch)

	logCount := batch.appendLogs(ld, hasEventName)
	if logCount == 0 {
		return true, nil
	}

	processDuration := time.Since(processStart)
	networkStart := time.Now()
	if err := f.doInsert(ctx, pool, blockSQL, batch, hasEventName); err != nil {
		return true, fmt.Errorf("logs insert failed: %w", err)
	}

	f.logger.Debug("insert logs (ch-go)",
		zap.Int("records", logCount),
		zap.String("process_cost", processDuration.String()),
		zap.String("network_cost", time.Since(networkStart).String()),
		zap.String("total_cost", time.Since(processStart).String()))
	return true, nil
}

func (f *fastNativeLogs) doInsert(ctx context.Context, pool *chpool.Pool, blockSQL string, batch *fastLogsBatch, hasEventName bool) error {
	// Bound stale-socket retries to current pool size + 1 so a ClickHouse restart or
	// load-balancer idle drop drains dead pre-existing sockets without failing a batch,
	// while a genuinely unreachable server fails fast on dial.
	maxAttempts := max(int(pool.Stat().TotalResources())+1, 2)

	nowNano := time.Now().UnixNano()
	prevNano := f.lastActiveNano.Load()
	checkIdlePing := prevNano > 0 && time.Duration(nowNano-prevNano) > idlePingThreshold

	for range maxAttempts {
		conn, err := pool.Acquire(ctx)
		if err != nil {
			return err
		}

		if checkIdlePing {
			pingCtx, cancel := context.WithTimeout(ctx, idlePingTimeout)
			pingErr := conn.Ping(pingCtx)
			cancel()
			if pingErr != nil {
				_ = conn.Close()
				if ctx.Err() != nil {
					return ctx.Err()
				}
				continue
			}
		}

		batch.severityText.prepared = false
		err = conn.Do(ctx, ch.Query{
			Body:  blockSQL,
			Input: batch.input(hasEventName),
		})
		if err == nil {
			conn.Release()
			f.lastActiveNano.Store(time.Now().UnixNano())
			return nil
		}

		// Server-side ClickHouse exceptions leave TCP framing intact; any I/O or protocol
		// error leaves ch.Client.IsClosed()==false and must call conn.Close() so chpool
		// destroys the broken socket instead of returning it to the pool.
		if ch.IsException(err) {
			conn.Release()
			f.lastActiveNano.Store(time.Now().UnixNano())
			return err
		}
		_ = conn.Close()

		// Prepare()/sendInput runs strictly after ClickHouse receives sendQuery and replies
		// with the ServerCodeData column header block. If !prepared, zero data rows were sent,
		// so retrying on a fresh connection cannot duplicate rows.
		if batch.severityText.prepared || ctx.Err() != nil {
			return err
		}
	}
	return fmt.Errorf("exhausted stale connection retries")
}

func (f *fastNativeLogs) acquireBatch() *fastLogsBatch {
	select {
	case b := <-f.batchPool:
		return b
	default:
		return newFastLogsBatch()
	}
}

func (f *fastNativeLogs) releaseBatch(b *fastLogsBatch) {
	if b.allocatedBytes() > maxPooledBatchBytes {
		return
	}
	b.reset()
	select {
	case f.batchPool <- b:
	default:
	}
}

// dictColStr implements proto.ColumnOf[string], proto.Stateful, and proto.Preparable
// on top of ch-go's built-in proto.ColLowCardinalityRaw using pointer-free Keys32
// row positions and a clear()-reused dictionary map. Unlike generic ColLowCardinality[string]
// (which keeps []string per row and allocates make([]int, N) >10 MiB on the heap in Prepare()
// for 50k-row Map keys), dictColStr holds zero Go pointers per row and zero Prepare() allocs.
type dictColStr struct {
	dict     proto.ColStr
	index    map[string]uint32
	raw      proto.ColLowCardinalityRaw
	prepared bool
}

func (d *dictColStr) init() {
	if d.index == nil {
		d.index = make(map[string]uint32, 256)
	}
	d.raw.Index = &d.dict
	d.raw.Key = proto.KeyUInt8
	if d.dict.Rows() == 0 {
		d.dict.Append("")
		d.index[""] = 0
	}
}

func (d *dictColStr) reset() {
	// In Go, clear(map) never shrinks allocated hash buckets. If an anomalous batch
	// (e.g. dynamic UUIDs in attribute keys) grew the dictionary past maxRetainedDictKeys,
	// reallocate a compact map + ColStr so GC reclaims the spike immediately.
	if d.index == nil || len(d.index) > maxRetainedDictKeys {
		d.dict = proto.ColStr{}
		d.raw.Index = &d.dict
		d.index = make(map[string]uint32, 256)
	} else {
		d.dict.Reset()
		clear(d.index)
	}
	d.dict.Append("")
	d.index[""] = 0
	d.raw.Keys8.Reset()
	d.raw.Keys16.Reset()
	d.raw.Keys32.Reset()
	d.raw.Keys64.Reset()
	d.raw.Key = proto.KeyUInt8
	d.prepared = false
}

func (d *dictColStr) intern(s string) uint32 {
	if idx, ok := d.index[s]; ok {
		return idx
	}
	idx := uint32(d.dict.Rows())
	d.dict.Append(s)
	d.index[strings.Clone(s)] = idx
	return idx
}

func (d *dictColStr) Append(v string) {
	d.raw.Keys32.Append(d.intern(v))
}

func (d *dictColStr) AppendArr(vs []string) {
	for _, v := range vs {
		d.Append(v)
	}
}

func (d *dictColStr) appendIdx(idx uint32) {
	d.raw.Keys32.Append(idx)
}

func (d *dictColStr) Row(i int) string {
	switch d.raw.Key {
	case proto.KeyUInt8:
		if i < len(d.raw.Keys8) {
			return d.dict.Row(int(d.raw.Keys8[i]))
		}
	case proto.KeyUInt16:
		if i < len(d.raw.Keys16) {
			return d.dict.Row(int(d.raw.Keys16[i]))
		}
	case proto.KeyUInt64:
		if i < len(d.raw.Keys64) {
			return d.dict.Row(int(d.raw.Keys64[i]))
		}
	}
	return d.dict.Row(int(d.raw.Keys32[i]))
}

func (d *dictColStr) allocatedBytes() int {
	return colStrCap(&d.dict) + cap(d.raw.Keys32)*4 + cap(d.raw.Keys16)*2 + cap(d.raw.Keys8)
}

func (d *dictColStr) Type() proto.ColumnType {
	return d.raw.Type()
}

func (d *dictColStr) Rows() int {
	if len(d.raw.Keys32) > 0 || (len(d.raw.Keys8) == 0 && len(d.raw.Keys16) == 0 && len(d.raw.Keys64) == 0) {
		return len(d.raw.Keys32)
	}
	return d.raw.Rows()
}

func (d *dictColStr) Prepare() error {
	d.prepared = true
	dictSize := d.dict.Rows()
	n := len(d.raw.Keys32)
	switch {
	case dictSize <= 256:
		if cap(d.raw.Keys8) < n {
			d.raw.Keys8 = make(proto.ColUInt8, n)
		} else {
			d.raw.Keys8 = d.raw.Keys8[:n]
		}
		for i, v := range d.raw.Keys32 {
			d.raw.Keys8[i] = uint8(v)
		}
		d.raw.Key = proto.KeyUInt8
	case dictSize <= 65536:
		if cap(d.raw.Keys16) < n {
			d.raw.Keys16 = make(proto.ColUInt16, n)
		} else {
			d.raw.Keys16 = d.raw.Keys16[:n]
		}
		for i, v := range d.raw.Keys32 {
			d.raw.Keys16[i] = uint16(v)
		}
		d.raw.Key = proto.KeyUInt16
	default:
		d.raw.Key = proto.KeyUInt32
	}
	return nil
}

func (d *dictColStr) EncodeState(b *proto.Buffer)               { d.raw.EncodeState(b) }
func (d *dictColStr) DecodeState(r *proto.Reader) error         { return d.raw.DecodeState(r) }
func (d *dictColStr) EncodeColumn(b *proto.Buffer)              { d.raw.EncodeColumn(b) }
func (d *dictColStr) WriteColumn(w *proto.Writer)               { d.raw.WriteColumn(w) }
func (d *dictColStr) DecodeColumn(r *proto.Reader, n int) error { return d.raw.DecodeColumn(r, n) }
func (d *dictColStr) Reset()                                    { d.reset() }

// attrEntry caches sorted, deduplicated (key, val, keyID) tuples once per ResourceLogs
// or ScopeLogs group so rows sharing a Resource neither re-stringify pcommon.Value nor
// re-hash map keys on every row.
type attrEntry struct {
	key   string
	val   string
	keyID uint32
}

func appendPreencodedMap(m *proto.ColMap[string, string], keys *dictColStr, vals *proto.ColStr, entries []attrEntry) {
	for i := range entries {
		keys.appendIdx(entries[i].keyID)
		vals.Append(entries[i].val)
	}
	m.Offsets.Append(uint64(vals.Rows()))
}

func appendSortedMap(m *proto.ColMap[string, string], keys *dictColStr, vals *proto.ColStr, entries []attrEntry) {
	for i := range entries {
		keys.Append(entries[i].key)
		vals.Append(entries[i].val)
	}
	m.Offsets.Append(uint64(vals.Rows()))
}

type fastLogsBatch struct {
	timestamp          proto.ColDateTime64
	traceID            proto.ColStr
	spanID             proto.ColStr
	traceFlags         proto.ColUInt8
	severityText       dictColStr
	severityNumber     proto.ColUInt8
	serviceName        dictColStr
	body               proto.ColStr
	resourceSchemaURL  dictColStr
	resAttrKeys        dictColStr
	resAttrVals        proto.ColStr
	resourceAttributes *proto.ColMap[string, string]
	scopeSchemaURL     dictColStr
	scopeName          proto.ColStr
	scopeVersion       dictColStr
	scopeAttrKeys      dictColStr
	scopeAttrVals      proto.ColStr
	scopeAttributes    *proto.ColMap[string, string]
	logAttrKeys        dictColStr
	logAttrVals        proto.ColStr
	logAttributes      *proto.ColMap[string, string]
	eventName          proto.ColStr

	resEntries   []attrEntry
	scopeEntries []attrEntry
	logEntries   []attrEntry

	input15 proto.Input
	input16 proto.Input
}

func newFastLogsBatch() *fastLogsBatch {
	b := &fastLogsBatch{}
	b.timestamp.WithPrecision(proto.PrecisionNano)
	b.severityText.init()
	b.serviceName.init()
	b.resourceSchemaURL.init()
	b.resAttrKeys.init()
	b.resourceAttributes = proto.NewMap[string, string](&b.resAttrKeys, &b.resAttrVals)
	b.scopeSchemaURL.init()
	b.scopeVersion.init()
	b.scopeAttrKeys.init()
	b.scopeAttributes = proto.NewMap[string, string](&b.scopeAttrKeys, &b.scopeAttrVals)
	b.logAttrKeys.init()
	b.logAttributes = proto.NewMap[string, string](&b.logAttrKeys, &b.logAttrVals)

	b.resEntries = make([]attrEntry, 0, 32)
	b.scopeEntries = make([]attrEntry, 0, 8)
	b.logEntries = make([]attrEntry, 0, 32)

	base := []proto.InputColumn{
		{Name: "Timestamp", Data: &b.timestamp},
		{Name: "TraceId", Data: &b.traceID},
		{Name: "SpanId", Data: &b.spanID},
		{Name: "TraceFlags", Data: &b.traceFlags},
		{Name: "SeverityText", Data: &b.severityText},
		{Name: "SeverityNumber", Data: &b.severityNumber},
		{Name: "ServiceName", Data: &b.serviceName},
		{Name: "Body", Data: &b.body},
		{Name: "ResourceSchemaUrl", Data: &b.resourceSchemaURL},
		{Name: "ResourceAttributes", Data: b.resourceAttributes},
		{Name: "ScopeSchemaUrl", Data: &b.scopeSchemaURL},
		{Name: "ScopeName", Data: &b.scopeName},
		{Name: "ScopeVersion", Data: &b.scopeVersion},
		{Name: "ScopeAttributes", Data: b.scopeAttributes},
		{Name: "LogAttributes", Data: b.logAttributes},
	}
	b.input15 = base
	b.input16 = append(append([]proto.InputColumn(nil), base...), proto.InputColumn{
		Name: "EventName",
		Data: &b.eventName,
	})
	return b
}

func colStrCap(c *proto.ColStr) int {
	return cap(c.Buf) + cap(c.Pos)*16
}

func (b *fastLogsBatch) allocatedBytes() int {
	return cap(b.timestamp.Data)*8 +
		colStrCap(&b.traceID) + colStrCap(&b.spanID) +
		cap(b.traceFlags) + cap(b.severityNumber) +
		b.severityText.allocatedBytes() +
		b.serviceName.allocatedBytes() +
		colStrCap(&b.body) +
		b.resourceSchemaURL.allocatedBytes() +
		cap(b.resourceAttributes.Offsets)*8 + b.resAttrKeys.allocatedBytes() + colStrCap(&b.resAttrVals) +
		b.scopeSchemaURL.allocatedBytes() +
		colStrCap(&b.scopeName) +
		b.scopeVersion.allocatedBytes() +
		cap(b.scopeAttributes.Offsets)*8 + b.scopeAttrKeys.allocatedBytes() + colStrCap(&b.scopeAttrVals) +
		cap(b.logAttributes.Offsets)*8 + b.logAttrKeys.allocatedBytes() + colStrCap(&b.logAttrVals) +
		colStrCap(&b.eventName)
}

func (b *fastLogsBatch) reset() {
	b.timestamp.Reset()
	b.traceID.Reset()
	b.spanID.Reset()
	b.traceFlags.Reset()
	b.severityText.reset()
	b.severityNumber.Reset()
	b.serviceName.reset()
	b.body.Reset()
	b.resourceSchemaURL.reset()
	b.resourceAttributes.Reset()
	b.scopeSchemaURL.reset()
	b.scopeName.Reset()
	b.scopeVersion.reset()
	b.scopeAttributes.Reset()
	b.logAttributes.Reset()
	b.eventName.Reset()

	clear(b.resEntries[:cap(b.resEntries)])
	b.resEntries = b.resEntries[:0]
	clear(b.scopeEntries[:cap(b.scopeEntries)])
	b.scopeEntries = b.scopeEntries[:0]
	clear(b.logEntries[:cap(b.logEntries)])
	b.logEntries = b.logEntries[:0]
}

func (b *fastLogsBatch) input(hasEventName bool) proto.Input {
	if hasEventName {
		return b.input16
	}
	return b.input15
}

func valueToString(v pcommon.Value) string {
	if v.Type() == pcommon.ValueTypeStr {
		return v.Str()
	}
	return v.AsString()
}

// collectSortedUniqueEntries converts a pcommon.Map into lexicographically sorted,
// deduplicated attrEntry pairs (last value wins on duplicate protobuf keys),
// matching clickhouse-go's orderedmap.CollectN semantics.
func collectSortedUniqueEntries(dst []attrEntry, m pcommon.Map, internKeys *dictColStr) []attrEntry {
	dst = dst[:0]
	n := m.Len()
	if n == 0 {
		return dst
	}
	if cap(dst) < n {
		dst = make([]attrEntry, 0, max(n, 32))
	}
	m.Range(func(k string, v pcommon.Value) bool {
		dst = append(dst, attrEntry{key: k, val: valueToString(v)})
		return true
	})

	if len(dst) <= 32 {
		for i := 1; i < len(dst); i++ {
			cur := dst[i]
			j := i - 1
			for j >= 0 && dst[j].key > cur.key {
				dst[j+1] = dst[j]
				j--
			}
			dst[j+1] = cur
		}
	} else {
		slices.SortStableFunc(dst, func(a, b attrEntry) int {
			return cmp.Compare(a.key, b.key)
		})
	}

	out := 0
	for i := range dst {
		if i+1 < len(dst) && dst[i+1].key == dst[i].key {
			continue
		}
		if internKeys != nil {
			dst[i].keyID = internKeys.intern(dst[i].key)
		}
		dst[out] = dst[i]
		out++
	}
	clear(dst[out:])
	return dst[:out]
}

func (b *fastLogsBatch) appendLogs(ld plog.Logs, hasEventName bool) int {
	var logCount int
	var traceHex [32]byte
	var spanHex [16]byte

	rsLogs := ld.ResourceLogs()
	for i := range rsLogs.Len() {
		logs := rsLogs.At(i)
		slSlice := logs.ScopeLogs()
		if slSlice.Len() == 0 {
			continue
		}

		resAttr := logs.Resource().Attributes()
		serviceNameIdx := b.serviceName.intern(internal.GetServiceName(resAttr))
		resURLIdx := b.resourceSchemaURL.intern(logs.SchemaUrl())
		b.resEntries = collectSortedUniqueEntries(b.resEntries, resAttr, &b.resAttrKeys)

		for j := range slSlice.Len() {
			scopeLog := slSlice.At(j)
			scopeLogRecords := scopeLog.LogRecords()
			if scopeLogRecords.Len() == 0 {
				continue
			}

			scopeURLIdx := b.scopeSchemaURL.intern(scopeLog.SchemaUrl())
			scopeLogScope := scopeLog.Scope()
			scopeName := scopeLogScope.Name()
			scopeVerIdx := b.scopeVersion.intern(scopeLogScope.Version())
			b.scopeEntries = collectSortedUniqueEntries(b.scopeEntries, scopeLogScope.Attributes(), &b.scopeAttrKeys)

			for k := range scopeLogRecords.Len() {
				r := scopeLogRecords.At(k)

				ts := r.Timestamp()
				if ts == 0 {
					ts = r.ObservedTimestamp()
				}
				b.timestamp.AppendRaw(proto.DateTime64(ts))

				if tid := r.TraceID(); tid.IsEmpty() {
					b.traceID.Append("")
				} else {
					hex.Encode(traceHex[:], tid[:])
					b.traceID.AppendBytes(traceHex[:])
				}

				if sid := r.SpanID(); sid.IsEmpty() {
					b.spanID.Append("")
				} else {
					hex.Encode(spanHex[:], sid[:])
					b.spanID.AppendBytes(spanHex[:])
				}

				b.traceFlags.Append(uint8(r.Flags()))
				b.severityText.Append(r.SeverityText())
				b.severityNumber.Append(uint8(r.SeverityNumber()))
				b.serviceName.appendIdx(serviceNameIdx)
				b.body.Append(valueToString(r.Body()))
				b.resourceSchemaURL.appendIdx(resURLIdx)
				appendPreencodedMap(b.resourceAttributes, &b.resAttrKeys, &b.resAttrVals, b.resEntries)
				b.scopeSchemaURL.appendIdx(scopeURLIdx)
				b.scopeName.Append(scopeName)
				b.scopeVersion.appendIdx(scopeVerIdx)
				appendPreencodedMap(b.scopeAttributes, &b.scopeAttrKeys, &b.scopeAttrVals, b.scopeEntries)
				b.logEntries = collectSortedUniqueEntries(b.logEntries, r.Attributes(), nil)
				appendSortedMap(b.logAttributes, &b.logAttrKeys, &b.logAttrVals, b.logEntries)

				if hasEventName {
					b.eventName.Append(r.EventName())
				}
				logCount++
			}
		}
	}
	return logCount
}

func describeTableColumns(ctx context.Context, db driver.Conn, database, table string) (map[string]string, map[string]bool, error) {
	rows, err := db.Query(ctx, fmt.Sprintf("DESC TABLE %q.%q", database, table))
	if err != nil {
		return nil, nil, fmt.Errorf("describe table columns: %w", err)
	}
	colTypes := make(map[string]string, 32)
	nonInsertable := make(map[string]bool)
	for rows.Next() {
		var name, colType, defaultType, skip string
		if scanErr := rows.Scan(&name, &colType, &defaultType, &skip, &skip, &skip, &skip); scanErr != nil {
			_ = rows.Close()
			return nil, nil, fmt.Errorf("scan table column: %w", scanErr)
		}
		colTypes[name] = colType
		switch strings.ToUpper(defaultType) {
		case "MATERIALIZED", "ALIAS", "EPHEMERAL":
			nonInsertable[name] = true
		}
	}
	if closeErr := rows.Close(); closeErr != nil {
		return nil, nil, fmt.Errorf("describe table columns close: %w", closeErr)
	}
	return colTypes, nonInsertable, nil
}

func isCanonicalLogsSchema(colTypes map[string]string, nonInsertable map[string]bool, hasEventName bool) bool {
	for _, want := range canonicalBaseLogsColumns {
		gotType, ok := colTypes[want.name]
		if !ok || nonInsertable[want.name] || gotType != want.typ {
			return false
		}
	}
	if hasEventName {
		gotType, ok := colTypes[logsColumnEventName]
		if !ok || nonInsertable[logsColumnEventName] || gotType != "String" {
			return false
		}
	}
	return true
}

func resolveCompression(opt *clickhouse.Options) (ch.Compression, ch.CompressionLevel, bool) {
	if opt.Compression == nil {
		return ch.CompressionDisabled, 0, true
	}
	level := ch.CompressionLevel(opt.Compression.Level)
	switch opt.Compression.Method {
	case clickhouse.CompressionNone:
		return ch.CompressionDisabled, 0, true
	case clickhouse.CompressionLZ4:
		return ch.CompressionLZ4, level, true
	case clickhouse.CompressionLZ4HC:
		return ch.CompressionLZ4HC, level, true
	case clickhouse.CompressionZSTD:
		return ch.CompressionZSTD, level, true
	default:
		return ch.CompressionDisabled, 0, false
	}
}

func canUseFastNativePool(opt *clickhouse.Options) bool {
	// Single-endpoint Native TCP/TLS uses ch-go's built-in dialer directly;
	// multi-host DSNs, HTTP endpoints, and custom dial hooks fall back to clickhouse-go.
	if opt == nil || opt.Protocol != clickhouse.Native || len(opt.Addr) != 1 {
		return false
	}
	if opt.DialContext != nil || opt.DialStrategy != nil || opt.GetJWT != nil {
		return false
	}
	_, _, ok := resolveCompression(opt)
	return ok
}

func convertChSettings(in clickhouse.Settings) []ch.Setting {
	if len(in) == 0 {
		return nil
	}
	out := make([]ch.Setting, 0, len(in))
	for k, v := range in {
		if cv, ok := v.(clickhouse.CustomSetting); ok {
			out = append(out, ch.Setting{Key: k, Value: cv.Value, Custom: true})
			continue
		}
		out = append(out, ch.Setting{Key: k, Value: fmt.Sprint(v), Important: true})
	}
	return out
}

func formatClientName(opt *clickhouse.Options, collectorVersion string) string {
	if len(opt.ClientInfo.Products) > 0 {
		parts := make([]string, 0, len(opt.ClientInfo.Products))
		for _, p := range opt.ClientInfo.Products {
			if p.Version != "" {
				parts = append(parts, p.Name+"/"+p.Version)
			} else if p.Name != "" {
				parts = append(parts, p.Name)
			}
		}
		if len(parts) > 0 {
			return strings.Join(parts, " ")
		}
	}
	if collectorVersion != "" {
		return "otelcol/" + collectorVersion
	}
	return "otelcol"
}

func buildChPool(ctx context.Context, opt *clickhouse.Options, database, collectorVersion string) (*chpool.Pool, error) {
	if !canUseFastNativePool(opt) {
		return nil, nil
	}
	compression, compressionLevel, ok := resolveCompression(opt)
	if !ok {
		return nil, nil
	}

	dialTimeout := opt.DialTimeout
	if dialTimeout <= 0 {
		dialTimeout = 30 * time.Second
	}
	readTimeout := opt.ReadTimeout
	if readTimeout <= 0 {
		readTimeout = 300 * time.Second
	}
	maxConns := int32(opt.MaxOpenConns)
	if maxConns <= 0 {
		maxConns = 16
	}

	addr := opt.Addr[0]
	tlsCfg := opt.TLS
	if tlsCfg != nil {
		tlsCfg = tlsCfg.Clone()
		if tlsCfg.ServerName == "" && !tlsCfg.InsecureSkipVerify {
			if host, _, err := net.SplitHostPort(addr); err == nil && host != "" {
				tlsCfg.ServerName = host
			}
		}
	}

	return chpool.New(ctx, chpool.Options{
		MaxConns:          maxConns,
		MaxConnLifetime:   opt.ConnMaxLifetime,
		MaxConnIdleTime:   maxPoolConnIdleTime,
		HealthCheckPeriod: poolHealthCheckEvery,
		ClientOptions: ch.Options{
			Address:          addr,
			Database:         database,
			User:             opt.Auth.Username,
			Password:         opt.Auth.Password,
			TLS:              tlsCfg,
			Compression:      compression,
			CompressionLevel: compressionLevel,
			DialTimeout:      dialTimeout,
			ReadTimeout:      readTimeout,
			ClientName:       formatClientName(opt, collectorVersion),
			Settings:         convertChSettings(opt.Settings),
		},
	})
}

func extractInsertHeaderSQL(insertSQL string) string {
	if idx := strings.LastIndex(strings.ToUpper(insertSQL), "VALUES"); idx >= 0 {
		return insertSQL[:idx+len("VALUES")]
	}
	return insertSQL
}
