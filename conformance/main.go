// Ведущая программа общих сценариев (conformance/scenarios.json) для библиотеки Go.
// Читает описание сценария (файл из аргумента), выполняет вызовы библиотеки и печатает одну строку JSON: результаты
// операций, ход выполнения и ошибки в виде, общем для всех пяти языков.
package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	vub "github.com/TekoSoftware/vub-sdk-go"
)

type spec struct {
	BaseURL string                    `json:"base_url"`
	Workdir string                    `json:"workdir"`
	Clients map[string]map[string]any `json:"clients"`
	Options map[string]any            `json:"options"`
	Ops     []map[string]any          `json:"ops"`
}

var (
	in      spec
	clients = map[string]*vub.Client{}
	events  = [][]any{}
)

func num(m map[string]any, key string) (float64, bool) {
	v, ok := m[key].(float64)
	return v, ok
}

func clientOf(name string) (*vub.Client, error) {
	if c, ok := clients[name]; ok {
		return c, nil
	}
	conf := in.Clients[name]
	o := vub.Options{BaseURL: in.BaseURL}
	if key, ok := conf["key"].(string); ok {
		o.Key = key
	}
	if project, ok := num(conf, "project"); ok {
		o.Project = int(project)
	}
	if v, ok := num(in.Options, "poll_interval"); ok {
		o.PollInterval = time.Duration(v * float64(time.Second))
	}
	// Для проверок пауза по умолчанию выключена (1 нс: ноль в библиотеке значит «2 секунды»).
	o.MinPollInterval = time.Nanosecond
	if v, ok := num(in.Options, "min_poll_interval"); ok && v > 0 {
		o.MinPollInterval = time.Duration(v * float64(time.Second))
	}
	if v, ok := num(in.Options, "retry_delay"); ok {
		o.RetryDelay = time.Duration(v * float64(time.Second))
	}
	if v, ok := num(in.Options, "max_attempts"); ok {
		o.MaxAttempts = int(v)
	}
	if v, ok := num(in.Options, "busy_attempts"); ok {
		o.BusyAttempts = int(v)
	}
	if v, ok := in.Options["wait_credit_timeout"].(bool); ok {
		o.WaitCreditTimeout = v
	}
	c, err := vub.NewClient(o)
	if err != nil {
		return nil, err
	}
	clients[name] = c
	return c, nil
}

func onProgress(p vub.Progress) {
	var text, position any
	if p.Text != nil {
		text = *p.Text
	}
	if p.QueuePosition != nil {
		position = *p.QueuePosition
	}
	events = append(events, []any{p.Percent, p.State, position, text})
}

func filesOf(op map[string]any) map[string]string {
	files := map[string]string{}
	if raw, ok := op["files"].(map[string]any); ok {
		for name, path := range raw {
			files[name] = filepath.Join(in.Workdir, fmt.Sprint(path))
		}
	}
	return files
}

// itemsDone - сколько результатов вернула отмена пачкой, в том числе вместе с ошибкой.
var itemsDone int

func errorOf(err *vub.Error) map[string]any {
	out := map[string]any{
		"items_done": itemsDone,
		"kind":       err.Kind, "code": err.Code, "status": nilIf(err.Status == 0, err.Status), "message": err.Message,
		"field": nilIf(err.Field == "", err.Field), "retry_after": ptr(err.RetryAfter), "task": nilIf(err.Task == "", err.Task),
		"state": nilIf(err.State == "", err.State), "price": ptr(err.Price), "balance": ptr(err.Balance),
		"remaining": ptr(err.Remaining), "reserve": ptr(err.Reserve), "request_id": nilIf(err.RequestID == "", err.RequestID),
	}
	if err.LiftedByTopUp != nil {
		out["lifted_by_top_up"] = *err.LiftedByTopUp
	} else {
		out["lifted_by_top_up"] = nil
	}
	return out
}

func nilIf(cond bool, value any) any {
	if cond {
		return nil
	}
	return value
}

func ptr(p *float64) any {
	if p == nil {
		return nil
	}
	return *p
}

func timeoutOf(op map[string]any) time.Duration {
	if v, ok := num(op, "timeout"); ok {
		return time.Duration(v * float64(time.Second))
	}
	return 0
}

func many(ctx context.Context, op map[string]any, client *vub.Client) (any, error) {
	count := int(op["count"].(float64))
	concurrency := 100
	if v, ok := num(op, "concurrency"); ok {
		concurrency = int(v)
	}
	files := make(chan vub.File)
	go func() {
		defer close(files)
		for i := 0; i < count; i++ {
			files <- vub.File{Path: filepath.Join(in.Workdir, op["file"].(string))}
		}
	}()
	done, failures := 0, 0
	for outcome := range client.CreateMany(ctx, files, concurrency, 0, nil) {
		if outcome.Err != nil {
			failures++
		} else {
			done++
		}
	}
	return map[string]any{"count": count, "done": done, "errors": failures}, nil
}

func run(ctx context.Context, op map[string]any) (any, error) {
	name := "main"
	if v, ok := op["client"].(string); ok {
		name = v
	}
	client, err := clientOf(name)
	if err != nil {
		return nil, err
	}
	options := &vub.CreateOptions{Files: filesOf(op)}
	file := ""
	if v, ok := op["file"].(string); ok {
		file = filepath.Join(in.Workdir, v)
	}
	task, _ := op["task"].(string)
	switch op["op"] {
	case "create_and_wait":
		options.OnProgress, options.Timeout = onProgress, timeoutOf(op)
		return client.CreateAndWait(ctx, file, options)
	case "upload":
		return client.Upload(ctx, file, options)
	case "quote":
		return client.Quote(ctx, task)
	case "confirm":
		return client.Confirm(ctx, task)
	case "status":
		return client.Status(ctx, task)
	case "wait":
		return client.Wait(ctx, task, onProgress, timeoutOf(op))
	case "download":
		path, err := client.Download(ctx, task, filepath.Join(in.Workdir, op["path"].(string)))
		if err != nil {
			return nil, err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256(data)
		return map[string]any{"path": op["path"], "size": len(data), "sha256": hex.EncodeToString(sum[:])}, nil
	case "cancel":
		return client.Cancel(ctx, task)
	case "cancel_many":
		raw, _ := op["tasks"].([]any)
		tasks := make([]string, len(raw))
		for i, v := range raw {
			tasks[i] = fmt.Sprint(v)
		}
		items, balance, err := client.CancelMany(ctx, tasks)
		itemsDone = len(items)
		if err != nil {
			return nil, err
		}
		return map[string]any{"items": items, "balance": balance}, nil
	case "projects":
		projects, err := client.Projects(ctx)
		if err != nil {
			return nil, err
		}
		return map[string]any{"projects": projects}, nil
	case "balance":
		return client.Balance(ctx)
	case "create_many":
		return many(ctx, op, client)
	}
	return nil, fmt.Errorf("unknown op %v", op["op"])
}

func peakKib() int {
	file, err := os.Open("/proc/self/status")
	if err != nil {
		return 0
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		if strings.HasPrefix(scanner.Text(), "VmHWM:") {
			var kib int
			fmt.Sscanf(strings.TrimPrefix(scanner.Text(), "VmHWM:"), "%d", &kib)
			return kib
		}
	}
	return 0
}

func main() {
	raw, err := os.ReadFile(os.Args[1])
	if err != nil {
		panic(err)
	}
	if err := json.Unmarshal(raw, &in); err != nil {
		panic(err)
	}
	ctx := context.Background()
	results := []map[string]any{}
	for _, op := range in.Ops {
		value, err := run(ctx, op)
		var failure *vub.Error
		switch {
		case err == nil:
			results = append(results, map[string]any{"ok": true, "value": value})
		case errors.As(err, &failure):
			results = append(results, map[string]any{"ok": false, "error": errorOf(failure)})
		default:
			panic(err)
		}
	}
	line, _ := json.Marshal(map[string]any{"results": results, "events": events, "peak_kib": peakKib()})
	fmt.Println(string(line))
}
