package main

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

func TestFixtures(t *testing.T) {
	files, _ := filepath.Glob("testdata/*.jsonl")
	if len(files) == 0 {
		t.Fatal("no fixtures")
	}
	for _, f := range files {
		name := filepath.Base(f)
		want := porcupine.Ok
		if strings.HasPrefix(name, "illegal-") {
			want = porcupine.Illegal
		}
		t.Run(name, func(t *testing.T) {
			hdr, ops := load(f)
			h, _ := build(hdr, ops)
			got := porcupine.CheckOperationsTimeout(configModel(len(hdr.Types), hdr.Types, initialState(hdr)), h, time.Minute)
			if got != want {
				t.Fatalf("got %s, want %s", got, want)
			}
		})
	}
}

func TestBuildTranslatesOperations(t *testing.T) {
	hdr := Header{Types: []string{"a", "b"}, Initial: map[string]int32{"a": 5}}
	ops := []Op{
		{ID: 1, Client: 1, Kind: "write", Call: 10, Ret: 20, Status: "ok", Writes: map[string]int32{"a": 1, "b": 2}},
		{ID: 2, Client: 2, Kind: "write", Call: 11, Ret: 21, Status: "failed", Writes: map[string]int32{"a": 3}},
		{ID: 3, Client: 3, Kind: "write", Call: 12, Ret: 22, Status: "unknown", Writes: map[string]int32{"a": 4}},
		{ID: 4, Client: 4, Kind: "write", Call: 13, Ret: 23, Status: "unknown", Writes: map[string]int32{"b": 6}},
		{ID: 5, Client: 5, Kind: "read", Call: 30, Ret: 40, Status: "ok", Reads: map[string]int32{"a": 4, "b": 2}},
		{ID: 6, Client: 6, Kind: "read", Call: 31, Ret: 41, Status: "ok", Reads: map[string]int32{"a": 1, "b": 99}, Skipped: []string{"b"}},
		{ID: 7, Client: 7, Kind: "read", Call: 32, Ret: 42, Status: "failed"},
	}

	h, sum := build(hdr, ops)

	wantSummary := summary{Operations: 7, Checked: 4, Writes: 2, Reads: 2, PendingWrites: 1, DroppedFailed: 2, DroppedUnobserved: 1}
	if sum != wantSummary {
		t.Fatalf("summary %+v, want %+v", sum, wantSummary)
	}
	type row struct {
		client int
		call   int64
		ret    int64
		in     input
		out    output
	}
	var got []row
	for _, o := range h {
		got = append(got, row{o.ClientId, o.Call, o.Return, o.Input.(input), o.Output.(output)})
	}
	want := []row{
		{1, 10, 20, input{write: true, mask: 3, vals: [maxTypes]int32{1, 2}}, output{}},
		{3, 12, 40, input{write: true, mask: 1, vals: [maxTypes]int32{4}}, output{}},
		{5, 30, 40, input{}, output{vals: [maxTypes]int32{4, 2}}},
		{6, 31, 41, input{}, output{skip: 2, vals: [maxTypes]int32{1, 99}}},
	}
	if len(got) != len(want) {
		t.Fatalf("history %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("history[%d] %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestModelDescribesAndSteps(t *testing.T) {
	names := []string{"a", "b"}
	model := configModel(2, names, state{5, 6})

	write := input{write: true, mask: 1, vals: [maxTypes]int32{7}}
	if got := model.DescribeOperation(write, output{}); got != "write{a=7}" {
		t.Fatalf("write described as %q", got)
	}
	read := output{skip: 2, vals: [maxTypes]int32{7, 9}}
	if got := model.DescribeOperation(input{}, read); got != "read→{a=7,b=skipped}" {
		t.Fatalf("read described as %q", got)
	}
	if got := model.DescribeState(state{7, 6}); got != "{a=7,b=6}" {
		t.Fatalf("state described as %q", got)
	}
	ok, next := model.Step(state{5, 6}, write, output{})
	if !ok || next.(state) != (state{7, 6}) {
		t.Fatalf("write step gave %v %v", ok, next)
	}
	if ok, _ := model.Step(state{7, 6}, input{}, read); !ok {
		t.Fatal("a read agreeing on the unskipped register must pass")
	}
	if ok, _ := model.Step(state{8, 6}, input{}, read); ok {
		t.Fatal("a read disagreeing on a register must fail")
	}
	if model.Hash(state{7, 6}) != model.Hash(state{7, 6}) || model.Hash(state{7, 6}) == model.Hash(state{6, 7}) {
		t.Fatal("hash must be stable and tell states apart")
	}
	if !model.Equal(state{1, 2}, state{1, 2}) || model.Equal(state{1, 2}, state{2, 1}) {
		t.Fatal("equal must compare states")
	}
}
