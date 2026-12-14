package workflow

import (
	"bytes"
	"context"
	"encoding/json"
	"math"
	"reflect"
	"sort"
	"testing"
	"time"
)

const (
	producerID = "producer"
	consumerID = "consumer"
)

type payload struct {
	N int    `json:"n"`
	S string `json:"s"`
}

// testConfigs wires every key in inputs from the producer node to the consumer node.
func testConfigs(keys ...string) map[string]*NodeConfig {
	inputs := make(NodeInputConfig, len(keys))
	for _, key := range keys {
		inputs[key] = producerID
	}
	return map[string]*NodeConfig{
		producerID: {},
		consumerID: {Inputs: inputs},
	}
}

func testContext(configs map[string]*NodeConfig, pool *VariablePool, nodeID string) context.Context {
	run := &workflowRun{
		pool:        pool,
		nodeConfigs: configs,
	}
	return withNodeID(withWorkflowRun(context.Background(), run), nodeID)
}

// setValue stores value through the public Set API, as a producer node would.
func setValue(t *testing.T, configs map[string]*NodeConfig, pool *VariablePool, key string, value any) {
	t.Helper()
	if err := Set(testContext(configs, pool, producerID), producerID, key, value); err != nil {
		t.Fatalf("Set(%q): %v", key, err)
	}
}

// reload simulates a workflow resume: Dump the pool and Load it into a fresh pool.
func reload(t *testing.T, configs map[string]*NodeConfig, pool *VariablePool) *VariablePool {
	t.Helper()
	raw, err := pool.Dump()
	if err != nil {
		t.Fatalf("Dump: %v", err)
	}
	reloaded := NewVariablePool(configs)
	if err := reloaded.Load(raw); err != nil {
		t.Fatalf("Load: %v", err)
	}
	return reloaded
}

// assertGetRoundTrip checks that Get[T] returns want both in the same run and after Dump/Load.
func assertGetRoundTrip[T any](t *testing.T, value any, want T) {
	t.Helper()
	configs := testConfigs("v")
	pool := NewVariablePool(configs)
	setValue(t, configs, pool, "v", value)

	for name, p := range map[string]*VariablePool{
		"same run":     pool,
		"after reload": reload(t, configs, pool),
		"reload twice": reload(t, configs, reload(t, configs, pool)),
	} {
		got, err := Get[T](testContext(configs, p, consumerID), "v")
		if err != nil {
			t.Fatalf("%s: Get[%T]: %v", name, want, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: Get[%T] = %#v, want %#v", name, want, got, want)
		}
	}
}

func TestGetPreservesTypesAcrossDumpLoad(t *testing.T) {
	ts := time.Date(2026, 12, 14, 10, 30, 0, 123456789, time.UTC)

	t.Run("int", func(t *testing.T) { assertGetRoundTrip(t, 95, 95) })
	t.Run("negative int", func(t *testing.T) { assertGetRoundTrip(t, -7, -7) })
	t.Run("int64 above 2^53", func(t *testing.T) {
		// float64 cannot represent 2^53+1; a JSON -> any -> T path would corrupt it.
		assertGetRoundTrip(t, int64(1)<<53+1, int64(1)<<53+1)
	})
	t.Run("int64 max", func(t *testing.T) {
		assertGetRoundTrip(t, int64(math.MaxInt64), int64(math.MaxInt64))
	})
	t.Run("uint64 max", func(t *testing.T) {
		assertGetRoundTrip(t, uint64(math.MaxUint64), uint64(math.MaxUint64))
	})
	t.Run("float64", func(t *testing.T) { assertGetRoundTrip(t, 3.25, 3.25) })
	t.Run("whole float stays float64", func(t *testing.T) { assertGetRoundTrip(t, 2.0, 2.0) })
	t.Run("string", func(t *testing.T) { assertGetRoundTrip(t, "alpha", "alpha") })
	t.Run("empty string", func(t *testing.T) { assertGetRoundTrip(t, "", "") })
	t.Run("bool", func(t *testing.T) { assertGetRoundTrip(t, true, true) })
	t.Run("string slice", func(t *testing.T) {
		assertGetRoundTrip(t, []string{"a", "b"}, []string{"a", "b"})
	})
	t.Run("int slice", func(t *testing.T) {
		assertGetRoundTrip(t, []int{1, 2, 3}, []int{1, 2, 3})
	})
	t.Run("map", func(t *testing.T) {
		assertGetRoundTrip(t, map[string]int{"a": 1}, map[string]int{"a": 1})
	})
	t.Run("struct", func(t *testing.T) {
		assertGetRoundTrip(t, payload{N: 3, S: "x"}, payload{N: 3, S: "x"})
	})
	t.Run("struct pointer", func(t *testing.T) {
		assertGetRoundTrip(t, &payload{N: 3, S: "x"}, &payload{N: 3, S: "x"})
	})
	t.Run("nested struct", func(t *testing.T) {
		type outer struct {
			Items []payload          `json:"items"`
			Index map[string]payload `json:"index"`
		}
		in := outer{
			Items: []payload{{N: 1, S: "a"}},
			Index: map[string]payload{"k": {N: 2, S: "b"}},
		}
		assertGetRoundTrip(t, in, in)
	})
	t.Run("time", func(t *testing.T) { assertGetRoundTrip(t, ts, ts) })
	t.Run("duration", func(t *testing.T) {
		assertGetRoundTrip(t, 90*time.Second, 90*time.Second)
	})
	t.Run("bytes", func(t *testing.T) {
		assertGetRoundTrip(t, []byte{0, 1, 2, 255}, []byte{0, 1, 2, 255})
	})
	t.Run("nil pointer", func(t *testing.T) {
		assertGetRoundTrip[*payload](t, (*payload)(nil), nil)
	})
	t.Run("nil slice becomes nil", func(t *testing.T) {
		assertGetRoundTrip[[]string](t, []string(nil), nil)
	})
	t.Run("unicode string", func(t *testing.T) {
		assertGetRoundTrip(t, "火警<&>\u2028", "火警<&>\u2028")
	})
}

// Get[any] is inherently lossy because the caller did not pick a concrete type.
// This pins the behavior so a change is noticed.
func TestGetAnyUsesJSONDynamicTypes(t *testing.T) {
	configs := testConfigs("n", "obj")
	pool := NewVariablePool(configs)
	setValue(t, configs, pool, "n", 42)
	setValue(t, configs, pool, "obj", payload{N: 1, S: "x"})
	reloaded := reload(t, configs, pool)
	ctx := testContext(configs, reloaded, consumerID)

	n, err := Get[any](ctx, "n")
	if err != nil {
		t.Fatalf("Get[any](n): %v", err)
	}
	if _, ok := n.(float64); !ok {
		t.Fatalf("Get[any](n) type = %T, want float64", n)
	}

	obj, err := Get[any](ctx, "obj")
	if err != nil {
		t.Fatalf("Get[any](obj): %v", err)
	}
	if _, ok := obj.(map[string]any); !ok {
		t.Fatalf("Get[any](obj) type = %T, want map[string]any", obj)
	}
}

func TestGetTypeMismatchReturnsError(t *testing.T) {
	configs := testConfigs("s", "n", "obj", "big", "neg")
	pool := NewVariablePool(configs)
	setValue(t, configs, pool, "s", "alpha")
	setValue(t, configs, pool, "n", 1.5)
	setValue(t, configs, pool, "obj", payload{N: 1, S: "x"})
	setValue(t, configs, pool, "big", int64(math.MaxInt64))
	setValue(t, configs, pool, "neg", -1)
	reloaded := reload(t, configs, pool)
	ctx := testContext(configs, reloaded, consumerID)

	if _, err := Get[int](ctx, "s"); err == nil {
		t.Fatal("Get[int] on string: want error")
	}
	if _, err := Get[int](ctx, "n"); err == nil {
		t.Fatal("Get[int] on fractional number: want error, not silent truncation")
	}
	if _, err := Get[string](ctx, "obj"); err == nil {
		t.Fatal("Get[string] on object: want error")
	}
	if _, err := Get[int32](ctx, "big"); err == nil {
		t.Fatal("Get[int32] on int64 max: want overflow error, not silent wrap")
	}
	if _, err := Get[uint](ctx, "neg"); err == nil {
		t.Fatal("Get[uint] on negative number: want error")
	}
}

func TestGetErrors(t *testing.T) {
	configs := testConfigs("v")
	pool := NewVariablePool(configs)

	t.Run("value missing in pool", func(t *testing.T) {
		if _, err := Get[int](testContext(configs, pool, consumerID), "v"); err == nil {
			t.Fatal("want error for missing pool value")
		}
	})
	t.Run("input not configured", func(t *testing.T) {
		if _, err := Get[int](testContext(configs, pool, consumerID), "other"); err == nil {
			t.Fatal("want error for unconfigured input")
		}
	})
	t.Run("node not configured", func(t *testing.T) {
		if _, err := Get[int](testContext(configs, pool, "ghost"), "v"); err == nil {
			t.Fatal("want error for unknown node")
		}
	})
	t.Run("no workflow run in context", func(t *testing.T) {
		if _, err := Get[int](withNodeID(context.Background(), consumerID), "v"); err == nil {
			t.Fatal("want error without workflow run")
		}
	})
	t.Run("no node id in context", func(t *testing.T) {
		ctx := withWorkflowRun(context.Background(), &workflowRun{pool: pool, nodeConfigs: configs})
		if _, err := Get[int](ctx, "v"); err == nil {
			t.Fatal("want error without node ID")
		}
	})
}

func TestSetRejectsUnmarshalableValue(t *testing.T) {
	configs := testConfigs("v")
	pool := NewVariablePool(configs)

	if err := Set(testContext(configs, pool, producerID), producerID, "v", make(chan int)); err == nil {
		t.Fatal("Set(chan): want error")
	}
	if _, ok := pool.values.Load(VariableKey{NodeID: producerID, Key: "v"}); ok {
		t.Fatal("failed Set must not store a value")
	}
}

func TestSetOverwritesPreviousValue(t *testing.T) {
	configs := testConfigs("v")
	pool := NewVariablePool(configs)
	setValue(t, configs, pool, "v", 1)
	setValue(t, configs, pool, "v", 2)

	got, err := Get[int](testContext(configs, reload(t, configs, pool), consumerID), "v")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got != 2 {
		t.Fatalf("Get = %d, want 2", got)
	}
}

// Fields that encoding/json skips are lost by design; pin it so callers know.
func TestGetDropsFieldsJSONSkips(t *testing.T) {
	type withHidden struct {
		Visible string `json:"visible"`
		Skipped string `json:"-"`
		hidden  string
	}
	configs := testConfigs("v")
	pool := NewVariablePool(configs)
	setValue(t, configs, pool, "v", withHidden{Visible: "a", Skipped: "b", hidden: "c"})

	got, err := Get[withHidden](testContext(configs, reload(t, configs, pool), consumerID), "v")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Visible != "a" || got.Skipped != "" || got.hidden != "" {
		t.Fatalf("Get = %+v, want only Visible preserved", got)
	}
}

func TestBindPreservesTypesAfterDumpLoad(t *testing.T) {
	ts := time.Date(2026, 12, 14, 10, 30, 0, 0, time.UTC)
	configs := testConfigs("score", "big", "ratio", "name", "ok", "tags", "body", "bodyPtr", "at", "raw", "missing")
	pool := NewVariablePool(configs)
	setValue(t, configs, pool, "score", 7)
	setValue(t, configs, pool, "big", int64(1)<<53+1)
	setValue(t, configs, pool, "ratio", 0.5)
	setValue(t, configs, pool, "name", "alpha")
	setValue(t, configs, pool, "ok", true)
	setValue(t, configs, pool, "tags", []string{"a", "b"})
	setValue(t, configs, pool, "body", payload{N: 3, S: "x"})
	setValue(t, configs, pool, "bodyPtr", &payload{N: 4, S: "y"})
	setValue(t, configs, pool, "at", ts)
	setValue(t, configs, pool, "raw", json.RawMessage(`{"k":1}`))

	type input struct {
		Score   int             `workflow:"score"`
		Big     int64           `workflow:"big"`
		Ratio   float64         `workflow:"ratio"`
		Name    string          `workflow:"name"`
		OK      bool            `workflow:"ok"`
		Tags    []string        `workflow:"tags"`
		Body    payload         `workflow:"body"`
		BodyPtr *payload        `workflow:"bodyPtr"`
		At      time.Time       `workflow:"at"`
		Raw     json.RawMessage `workflow:"raw"`
		Skip    string          `workflow:"missing,optional"`
		NoTag   string
	}
	want := input{
		Score:   7,
		Big:     int64(1)<<53 + 1,
		Ratio:   0.5,
		Name:    "alpha",
		OK:      true,
		Tags:    []string{"a", "b"},
		Body:    payload{N: 3, S: "x"},
		BodyPtr: &payload{N: 4, S: "y"},
		At:      ts,
		Raw:     json.RawMessage(`{"k":1}`),
	}

	for name, p := range map[string]*VariablePool{
		"same run":     pool,
		"after reload": reload(t, configs, pool),
	} {
		var got input
		if err := Bind(testContext(configs, p, consumerID), &got); err != nil {
			t.Fatalf("%s: Bind: %v", name, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: Bind = %+v, want %+v", name, got, want)
		}
	}
}

func TestBindOptionalAndRequired(t *testing.T) {
	configs := testConfigs("present", "absent")
	pool := NewVariablePool(configs)
	setValue(t, configs, pool, "present", 5)
	reloaded := reload(t, configs, pool)
	ctx := testContext(configs, reloaded, consumerID)

	t.Run("optional missing keeps zero value", func(t *testing.T) {
		type input struct {
			Present int `workflow:"present,optional"`
			Absent  int `workflow:"absent,optional"`
		}
		var in input
		if err := Bind(ctx, &in); err != nil {
			t.Fatalf("Bind: %v", err)
		}
		if in.Present != 5 || in.Absent != 0 {
			t.Fatalf("Bind = %+v, want {5 0}", in)
		}
	})
	t.Run("optional missing does not overwrite existing field", func(t *testing.T) {
		type input struct {
			Absent int `workflow:"absent,optional"`
		}
		in := input{Absent: 9}
		if err := Bind(ctx, &in); err != nil {
			t.Fatalf("Bind: %v", err)
		}
		if in.Absent != 9 {
			t.Fatalf("Absent = %d, want 9 (unchanged)", in.Absent)
		}
	})
	t.Run("required missing fails", func(t *testing.T) {
		type input struct {
			Absent int `workflow:"absent"`
		}
		var in input
		if err := Bind(ctx, &in); err == nil {
			t.Fatal("want error for missing required input")
		}
	})
	t.Run("input not configured fails even if optional", func(t *testing.T) {
		type input struct {
			Ghost int `workflow:"ghost,optional"`
		}
		var in input
		if err := Bind(ctx, &in); err == nil {
			t.Fatal("want error for unconfigured input")
		}
	})
}

func TestBindErrors(t *testing.T) {
	configs := testConfigs("s", "n")
	pool := NewVariablePool(configs)
	setValue(t, configs, pool, "s", "alpha")
	setValue(t, configs, pool, "n", 1.5)
	ctx := testContext(configs, reload(t, configs, pool), consumerID)

	t.Run("non pointer", func(t *testing.T) {
		type input struct{}
		if err := Bind(ctx, input{}); err == nil {
			t.Fatal("want error for non-pointer")
		}
	})
	t.Run("pointer to non struct", func(t *testing.T) {
		var n int
		if err := Bind(ctx, &n); err == nil {
			t.Fatal("want error for pointer to non-struct")
		}
	})
	t.Run("string into int", func(t *testing.T) {
		type input struct {
			V int `workflow:"s"`
		}
		var in input
		if err := Bind(ctx, &in); err == nil {
			t.Fatal("want error binding string to int")
		}
	})
	t.Run("fractional into int", func(t *testing.T) {
		type input struct {
			V int `workflow:"n"`
		}
		var in input
		if err := Bind(ctx, &in); err == nil {
			t.Fatal("want error binding 1.5 to int")
		}
	})
	t.Run("unexported tagged field", func(t *testing.T) {
		type input struct {
			v string `workflow:"s"`
		}
		var in input
		if err := Bind(ctx, &in); err == nil {
			t.Fatal("want error for unexported field")
		}
	})
	t.Run("unknown node", func(t *testing.T) {
		type input struct {
			V string `workflow:"s"`
		}
		var in input
		if err := Bind(testContext(configs, pool, "ghost"), &in); err == nil {
			t.Fatal("want error for unknown node")
		}
	})
}

func TestDumpLoad(t *testing.T) {
	configs := testConfigs("a", "b")

	t.Run("empty pool round trips", func(t *testing.T) {
		pool := NewVariablePool(configs)
		raw, err := pool.Dump()
		if err != nil {
			t.Fatalf("Dump: %v", err)
		}
		reloaded := NewVariablePool(configs)
		if err := reloaded.Load(raw); err != nil {
			t.Fatalf("Load(%s): %v", raw, err)
		}
		if got := countValues(reloaded); got != 0 {
			t.Fatalf("reloaded pool has %d values, want 0", got)
		}
	})

	t.Run("dump keeps raw JSON bytes untouched", func(t *testing.T) {
		pool := NewVariablePool(configs)
		setValue(t, configs, pool, "a", int64(1)<<53+1)
		setValue(t, configs, pool, "b", payload{N: 1, S: "x"})

		raw, err := pool.Dump()
		if err != nil {
			t.Fatalf("Dump: %v", err)
		}
		var records []VariableRecord
		if err := json.Unmarshal(raw, &records); err != nil {
			t.Fatalf("Unmarshal dump: %v", err)
		}
		values := make(map[string]string, len(records))
		for _, record := range records {
			values[record.Key] = string(record.Value)
		}
		if values["a"] != "9007199254740993" {
			t.Fatalf("dumped a = %s, want 9007199254740993", values["a"])
		}
		if values["b"] != `{"n":1,"s":"x"}` {
			t.Fatalf("dumped b = %s, want {\"n\":1,\"s\":\"x\"}", values["b"])
		}
	})

	t.Run("dump load dump is stable", func(t *testing.T) {
		pool := NewVariablePool(configs)
		setValue(t, configs, pool, "a", int64(1)<<53+1)
		setValue(t, configs, pool, "b", payload{N: 1, S: "x"})

		first, err := pool.Dump()
		if err != nil {
			t.Fatalf("Dump: %v", err)
		}
		reloaded := NewVariablePool(configs)
		if err := reloaded.Load(first); err != nil {
			t.Fatalf("Load: %v", err)
		}
		second, err := reloaded.Dump()
		if err != nil {
			t.Fatalf("Dump after Load: %v", err)
		}
		if !sameRecords(t, first, second) {
			t.Fatalf("dump changed after load:\nfirst:  %s\nsecond: %s", first, second)
		}
	})

	t.Run("load replaces existing values", func(t *testing.T) {
		pool := NewVariablePool(configs)
		setValue(t, configs, pool, "a", 1)
		other := NewVariablePool(configs)
		setValue(t, configs, other, "b", 2)
		raw, err := other.Dump()
		if err != nil {
			t.Fatalf("Dump: %v", err)
		}
		if err := pool.Load(raw); err != nil {
			t.Fatalf("Load: %v", err)
		}
		if _, ok := pool.values.Load(VariableKey{NodeID: producerID, Key: "a"}); ok {
			t.Fatal("Load must drop values that are not in the snapshot")
		}
		if _, ok := pool.values.Load(VariableKey{NodeID: producerID, Key: "b"}); !ok {
			t.Fatal("Load must restore values from the snapshot")
		}
	})

	t.Run("invalid load keeps existing values", func(t *testing.T) {
		pool := NewVariablePool(configs)
		setValue(t, configs, pool, "a", 1)
		if err := pool.Load([]byte(`not json`)); err == nil {
			t.Fatal("Load(invalid): want error")
		}
		got, err := Get[int](testContext(configs, pool, consumerID), "a")
		if err != nil {
			t.Fatalf("Get after failed Load: %v", err)
		}
		if got != 1 {
			t.Fatalf("Get = %d, want 1", got)
		}
	})

	t.Run("same key under different producers stays separate", func(t *testing.T) {
		cfg := map[string]*NodeConfig{
			"p1": {},
			"p2": {},
			"c1": {Inputs: NodeInputConfig{"v": "p1"}},
			"c2": {Inputs: NodeInputConfig{"v": "p2"}},
		}
		pool := NewVariablePool(cfg)
		if err := Set(testContext(cfg, pool, "p1"), "p1", "v", 1); err != nil {
			t.Fatalf("Set p1: %v", err)
		}
		if err := Set(testContext(cfg, pool, "p2"), "p2", "v", "two"); err != nil {
			t.Fatalf("Set p2: %v", err)
		}
		reloaded := reload(t, cfg, pool)

		one, err := Get[int](testContext(cfg, reloaded, "c1"), "v")
		if err != nil || one != 1 {
			t.Fatalf("c1 Get[int] = %d, %v, want 1", one, err)
		}
		two, err := Get[string](testContext(cfg, reloaded, "c2"), "v")
		if err != nil || two != "two" {
			t.Fatalf("c2 Get[string] = %q, %v, want two", two, err)
		}
	})
}

func countValues(pool *VariablePool) int {
	count := 0
	pool.values.Range(func(_, _ any) bool {
		count++
		return true
	})
	return count
}

// sameRecords compares two dumps ignoring record order (sync.Map iteration is unordered).
func sameRecords(t *testing.T, a, b []byte) bool {
	t.Helper()
	normalize := func(data []byte) []string {
		var records []VariableRecord
		if err := json.Unmarshal(data, &records); err != nil {
			t.Fatalf("Unmarshal dump: %v", err)
		}
		out := make([]string, 0, len(records))
		for _, record := range records {
			out = append(out, record.NodeID+"\x00"+record.Key+"\x00"+string(bytes.TrimSpace(record.Value)))
		}
		sort.Strings(out)
		return out
	}
	return reflect.DeepEqual(normalize(a), normalize(b))
}
