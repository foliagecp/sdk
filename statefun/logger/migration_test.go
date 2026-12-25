package logger

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"runtime"
	"testing"
)

func TestLevelFromCLI(t *testing.T) {
	for n, want := range []LogLevel{PanicLevel, FatalLevel, ErrorLevel, WarnLevel, InfoLevel, DebugLevel, TraceLevel} {
		if got, err := LevelFromCLI(n); err != nil || got != want {
			t.Errorf("level %d: got %v, %v; want %v", n, got, err, want)
		}
	}
	if got, err := LevelFromCLI(DefaultCLILevel); err != nil || got != InfoLevel {
		t.Fatalf("default: %v, %v", got, err)
	}
	for _, n := range []int{-2, -1, 7} {
		if _, err := LevelFromCLI(n); err == nil {
			t.Errorf("accepted %d", n)
		}
	}
}

func TestGlobalOptionsAndCaller(t *testing.T) {
	var buf bytes.Buffer
	l := GetLogger()
	t.Cleanup(func() { SetDefaultOptionsFull(Options{Level: InfoLevel, ReportCaller: true}) })
	SetDefaultOptions(&buf, ErrorLevel, false)
	l.Info(context.Background(), "hidden")
	if buf.Len() != 0 || l.levelVar.Level() != ErrorLevel {
		t.Fatal("existing logger ignored new threshold")
	}
	SetDefaultOptionsFull(Options{Output: &buf, JSONFormat: true, ReportCaller: true, InitialFields: map[string]any{"id": 42}})
	_, file, line, _ := runtime.Caller(0)
	l.Info(context.Background(), "test")
	l.Infof(context.Background(), "%s", "test")
	Logf(InfoLevel, "%s", "test")
	Logln(InfoLevel, "%s", "test")
	dec := json.NewDecoder(&buf)
	for i := 1; i <= 4; i++ {
		var entry struct {
			Source      slog.Source
			Caller, Msg string
			ID          int
		}
		if err := dec.Decode(&entry); err != nil {
			t.Fatal(err)
		}
		if entry.Caller != fmt.Sprintf("%s:%d", file, line+i) || entry.Source.File != file || entry.Source.Line != line+i || entry.Msg != "test" || entry.ID != 42 {
			t.Errorf("call %d: %+v", i, entry)
		}
	}
}

func TestFilteredFatal(t *testing.T) {
	if os.Getenv("SDK_LOGGER_FATAL_CHILD") == "1" {
		SetDefaultOptions(os.Stdout, PanicLevel, false)
		Logf(FatalLevel, "filtered")
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestFilteredFatal$")
	cmd.Env = append(os.Environ(), "SDK_LOGGER_FATAL_CHILD=1")
	out, err := cmd.CombinedOutput()
	if e, ok := err.(*exec.ExitError); !ok || e.ExitCode() != 1 || bytes.Contains(out, []byte("filtered")) {
		t.Fatalf("expected silent exit 1, got %v %s", err, out)
	}
}

func TestFilteredPanic(t *testing.T) {
	l := NewLogger(Options{Level: PanicLevel + 1})
	defer func() {
		if got := recover(); got != "panic 42" {
			t.Errorf("unexpected panic: %v", got)
		}
	}()
	l.Panicf(context.Background(), "panic %d", 42)
}
