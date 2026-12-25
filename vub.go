// Package vub - клиент публичного API Video Unique Booster: порядок «адрес - передача файла -
// подтверждение - ход - ссылка».
//
// Библиотека не считает и не присылает хэш, размер, тип, расширение и имя файла, ключа повтора нет: она передаёт файл
// потоком и называет серверу только номер проекта, названия настроек и номера заданий.
package vub

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultURL     = "https://cloud.videouniquebooster.com"
	apiPath        = "/api/v1"
	reconnecting   = "Переподключаюсь"
	batchSize      = 100
	confirmRepeats = 60
	maxServerPause = 60 * time.Second
	// limitPause - пауза после отказа по пределу, если сервер не назвал срок.
	limitPause = 60 * time.Second
)

// Options - настройки клиента. Key не указан - берётся переменная окружения VUB_KEY. Project - номер проекта.
type Options struct {
	Key     string
	Project int
	BaseURL string // по умолчанию боевой адрес или переменная VUB_API_URL
	// PollInterval - пауза между запросами хода; 0 - срок, который называет сервер. Пауза не короче 2 секунд:
	// сервер отвечает на опрос одного задания чаще ошибкой rate_limited.
	PollInterval time.Duration
	// MinPollInterval - нижняя граница паузы; 0 - 2 секунды. Меньшее значение нужно только проверкам библиотеки.
	MinPollInterval time.Duration
	// RetryDelay и MaxAttempts - повтор при обрыве связи (по умолчанию 1 с и 10 попыток, паузы 1, 2, 4... до 32 с).
	RetryDelay  time.Duration
	MaxAttempts int
	// BusyAttempts - сколько раз запрос уходит при ответе «сервер занят» (по умолчанию 4).
	BusyAttempts int
	// WaitCreditTimeout - после credit_timeout библиотека сама ждёт срок сервера и повторяет запрос адреса.
	WaitCreditTimeout bool
	HTTPClient        *http.Client
}

// Client - клиент одного API-ключа и одного проекта. Безопасен для одновременного использования из многих горутин.
type Client struct {
	key          string
	project      int
	root         string
	pollInterval time.Duration
	minPoll      time.Duration
	retryDelay   time.Duration
	maxAttempts  int
	busyAttempts int
	waitCredit   bool
	http         *http.Client
}

// Progress - ход задания для функции обратной связи.
type Progress struct {
	Percent       int
	State         string
	Text          *string
	QueuePosition *int
	Task          string
}

// CreateOptions - необязательные параметры создания видео.
type CreateOptions struct {
	Files      map[string]string // файлы настроек «из запроса»: {"watermark": "wm.png"}
	Project    int               // 0 - проект клиента
	OnProgress func(Progress)
	Timeout    time.Duration // свой срок ожидания готовности; 0 - без предела
}

type (
	Upload struct {
		Task      string  `json:"task"`
		State     string  `json:"state"`
		ExpiresAt *string `json:"expires_at"`
	}
	Quote struct {
		Price     float64  `json:"price"`
		Reserve   float64  `json:"reserve"`
		Balance   float64  `json:"balance"`
		Remaining *float64 `json:"remaining"`
		Enough    bool     `json:"enough"`
	}
	// Confirmation - ответ на «файл на месте»: queued или waiting (ждёт в очереди, повторять не нужно).
	Confirmation struct {
		Task          string  `json:"task"`
		State         string  `json:"state"`
		Price         float64 `json:"price"`
		Balance       float64 `json:"balance"`
		QueuePosition *int    `json:"queue_position"`
	}
	Reason struct {
		Code string `json:"code"`
		Text string `json:"text"`
	}
	Task struct {
		Task          string   `json:"task"`
		State         string   `json:"state"`
		Progress      int      `json:"progress"`
		StatusText    *string  `json:"status_text"`
		QueueAhead    int      `json:"queue_ahead"`
		QueuePosition *int     `json:"queue_position"`
		Price         *float64 `json:"price"`
		Spent         *float64 `json:"spent"`
		FileName      *string  `json:"file_name"`
		URL           *string  `json:"url"`
		URLExpiresAt  *string  `json:"url_expires_at"`
		ExpiresAt     *string  `json:"expires_at"`
		Reason        *Reason  `json:"reason"`
		RetryAfter    *float64 `json:"retry_after"`
	}
	// Project - проект аккаунта: Number передаётся в поле Project настроек, Name - название проекта.
	Project struct {
		Number int    `json:"number"`
		Name   string `json:"name"`
	}
	Balance struct {
		Balance   float64  `json:"balance"`
		Remaining *float64 `json:"remaining"`
	}
	Cancelled struct {
		Task     string  `json:"task"`
		State    string  `json:"state"`
		Refunded float64 `json:"refunded"`
		Balance  float64 `json:"balance"`
	}
	// CancelItem - результат отмены одного задания пачкой: Error - код отказа (например not_found) или пусто.
	CancelItem struct {
		Task     string  `json:"task"`
		State    *string `json:"state"`
		Refunded float64 `json:"refunded"`
		Error    string  `json:"error"`
	}
	// Outcome - итог одного файла из CreateMany: готовое задание Task или ошибка Err.
	Outcome struct {
		File string
		Task *Task
		Err  error
	}
)

// NewClient создаёт клиент. Без API-ключа (параметр и VUB_KEY) возвращает ошибку вида invalid_key.
func NewClient(o Options) (*Client, error) {
	key := o.Key
	if key == "" {
		key = os.Getenv("VUB_KEY")
	}
	if key == "" {
		return nil, &Error{Kind: KindInvalidKey, Code: "no_key", Message: "no API key: set Options.Key or VUB_KEY"}
	}
	root := o.BaseURL
	if root == "" {
		root = os.Getenv("VUB_API_URL")
	}
	if root == "" {
		root = defaultURL
	}
	c := &Client{
		key: key, project: o.Project, root: strings.TrimRight(root, "/"), pollInterval: o.PollInterval, minPoll: o.MinPollInterval,
		retryDelay: o.RetryDelay, maxAttempts: o.MaxAttempts, busyAttempts: o.BusyAttempts,
		waitCredit: o.WaitCreditTimeout, http: o.HTTPClient,
	}
	if c.minPoll == 0 {
		c.minPoll = minPollDefault
	}
	if c.retryDelay == 0 {
		c.retryDelay = time.Second
	}
	if c.maxAttempts == 0 {
		c.maxAttempts = 10
	}
	if c.busyAttempts == 0 {
		c.busyAttempts = 4
	}
	if c.http == nil {
		c.http = &http.Client{}
	}
	return c, nil
}

func (c *Client) backoff(attempt int) time.Duration {
	d := c.retryDelay << (attempt - 1)
	if attempt > 6 || d > c.retryDelay*32 {
		d = c.retryDelay * 32
	}
	return d
}

func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// minPollDefault - сервер отвечает на опрос одного задания не чаще раза в 2 секунды.
const minPollDefault = 2 * time.Second

func seconds(d float64) time.Duration { return time.Duration(d * float64(time.Second)) }

// once - один запрос без повторов: статус, Retry-After, идентификатор запроса (X-Request-Id) и тело.
func (c *Client) once(ctx context.Context, method, path string, body any) (int, *float64, string, []byte, error) {
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return 0, nil, "", nil, err
		}
		reader = bytes.NewReader(raw)
	}
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, c.root+apiPath+path, reader)
	if err != nil {
		return 0, nil, "", nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.key)
	req.Header.Set("User-Agent", "vub-video-go/0.1")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	reply, err := c.http.Do(req)
	if err != nil {
		return 0, nil, "", nil, err
	}
	defer reply.Body.Close()
	raw, err := io.ReadAll(reply.Body)
	if err != nil {
		return 0, nil, "", nil, err
	}
	var pause *float64
	if v, perr := strconv.ParseFloat(reply.Header.Get("Retry-After"), 64); perr == nil {
		pause = &v
	}
	return reply.StatusCode, pause, reply.Header.Get("X-Request-Id"), raw, nil
}

func lostError(what string, cause error) *Error {
	return &Error{Kind: KindConnectionLost, Code: "network", Message: fmt.Sprintf("%s: %v", what, cause), cause: cause}
}

// call - запрос API с повторами: обрыв связи и 502/504 повторяются attempts раз; «сервер занят» - BusyAttempts раз по
// срокам сервера; «подтверждение ещё идёт» - по сроку сервера. Повтор безопасен: подтверждение идемпотентно по номеру.
func (c *Client) call(ctx context.Context, method, path string, body any, out any, attempts int) (int, error) {
	if attempts == 0 {
		attempts = c.maxAttempts
	}
	lost, broken, waited := 0, 0, 0
	for {
		status, pause, ident, raw, err := c.once(ctx, method, path, body)
		if err == nil && (status == 502 || status == 504 || (status == 503 && !json.Valid(raw))) {
			err = fmt.Errorf("HTTP %d", status)
		}
		if err != nil {
			if ctx.Err() != nil {
				return 0, ctx.Err()
			}
			lost++
			if lost >= attempts {
				return 0, lostError("no connection to the server", err)
			}
			if serr := sleep(ctx, c.backoff(lost)); serr != nil {
				return 0, serr
			}
			continue
		}
		if status < 400 {
			if out != nil && len(raw) > 0 {
				if jerr := json.Unmarshal(raw, out); jerr != nil {
					return status, jerr
				}
			}
			return status, nil
		}
		if status == 500 && method == "GET" && broken+1 < attempts {
			// Пауза с двух RetryDelay: задание сервер отвечает не чаще раза в 2 секунды.
			broken++
			if serr := sleep(ctx, c.backoff(broken+1)); serr != nil {
				return 0, serr
			}
			continue
		}
		refusal := c.refusal(status, pause, ident, raw)
		delay, again := c.serverPause(refusal, waited)
		if !again {
			return status, refusal
		}
		waited++
		if serr := sleep(ctx, delay); serr != nil {
			return 0, serr
		}
	}
}

func (c *Client) refusal(status int, pause *float64, ident string, raw []byte) *Error {
	var wrapper struct {
		Error apiError `json:"error"`
	}
	if json.Unmarshal(raw, &wrapper) != nil {
		return &Error{Kind: KindRequestFailed, Code: fmt.Sprintf("http_%d", status), Message: fmt.Sprintf("HTTP %d", status), Status: status}
	}
	return fromResponse(status, wrapper.Error, pause, ident)
}

func (c *Client) serverPause(e *Error, waited int) (time.Duration, bool) {
	if e.Code == "confirm_in_progress" && waited < confirmRepeats {
		d := time.Second
		if e.RetryAfter != nil && *e.RetryAfter > 0 {
			d = min(seconds(*e.RetryAfter), 5*time.Second)
		}
		return d, true
	}
	if e.Kind == KindBusy && waited+1 < c.busyAttempts {
		d := c.backoff(waited + 1)
		if e.RetryAfter != nil {
			d = seconds(*e.RetryAfter)
		}
		return min(d, maxServerPause), true
	}
	return 0, false
}

// Projects - проекты аккаунта (не более 100): номер и название каждого.
func (c *Client) Projects(ctx context.Context) ([]Project, error) {
	var out struct {
		Projects []Project `json:"projects"`
	}
	if _, err := c.call(ctx, "GET", "/projects", nil, &out, 0); err != nil {
		return nil, err
	}
	return out.Projects, nil
}

// Balance - свободные кредиты и остаток суточного предела API-ключа (Remaining; nil - предела нет).
func (c *Client) Balance(ctx context.Context) (*Balance, error) {
	var out Balance
	_, err := c.call(ctx, "GET", "/balance", nil, &out, 0)
	return &out, err
}

type slot struct {
	URL     string            `json:"url"`
	Headers map[string]string `json:"headers"`
}

// Upload запрашивает адреса и передаёт файлы потоком. Задание не запущено, кредиты не списаны: дальше Confirm.
// OnProgress получает состояние credit_timeout, пока включён WaitCreditTimeout и библиотека ждёт срок сервера.
func (c *Client) Upload(ctx context.Context, file string, o *CreateOptions) (*Upload, error) {
	if o == nil {
		o = &CreateOptions{}
	}
	names := make([]string, 0, len(o.Files))
	for name := range o.Files {
		names = append(names, name)
	}
	sort.Strings(names)
	sources := [][2]string{{"video", file}}
	for _, name := range names {
		sources = append(sources, [2]string{name, o.Files[name]})
	}
	// До первого запроса: нечитаемый файл не заводит задание и не выдаётся за обрыв связи.
	for _, s := range sources {
		if err := checkSource(s[0], s[1]); err != nil {
			return nil, err
		}
	}
	project := c.project
	if o.Project != 0 {
		project = o.Project
	}
	body := map[string]any{"project": project}
	if len(names) > 0 {
		body["files"] = names
	}
	issued, err := c.issue(ctx, body, o.OnProgress)
	if err != nil {
		return nil, err
	}
	for _, s := range sources {
		target := issued.Upload.Files[s[0]]
		if s[0] == "video" {
			target = issued.Upload.Video
		}
		if err := c.put(ctx, target, s[1]); err != nil {
			return nil, ofTask(err, issued.Task)
		}
	}
	return &Upload{Task: issued.Task, State: issued.State, ExpiresAt: issued.ExpiresAt}, nil
}

type issued struct {
	Task      string  `json:"task"`
	State     string  `json:"state"`
	ExpiresAt *string `json:"expires_at"`
	Upload    struct {
		Video slot            `json:"video"`
		Files map[string]slot `json:"files"`
	} `json:"upload"`
}

func (c *Client) issue(ctx context.Context, body map[string]any, on func(Progress)) (*issued, error) {
	for {
		var out issued
		_, err := c.call(ctx, "POST", "/uploads", body, &out, 0)
		var e *Error
		if err == nil || !errors.As(err, &e) || e.Kind != KindCreditTimeout || !c.waitCredit {
			return &out, err
		}
		if on != nil {
			text := e.Message
			on(Progress{State: "credit_timeout", Text: &text})
		}
		pause := time.Second
		if e.RetryAfter != nil && *e.RetryAfter > 0 {
			pause = seconds(*e.RetryAfter)
		}
		if serr := sleep(ctx, pause); serr != nil {
			return nil, serr
		}
	}
}

// put - файл запросом PUT по адресу из ответа сервера; оборванная передача повторяется по тому же адресу.
func (c *Client) put(ctx context.Context, target slot, path string) error {
	for attempt := 1; ; attempt++ {
		failure, err := c.putOnce(ctx, target, path)
		if err != nil {
			return err
		}
		if failure == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt >= c.maxAttempts {
			return lostError("the file was not delivered", failure)
		}
		if serr := sleep(ctx, c.backoff(attempt)); serr != nil {
			return serr
		}
	}
}

// checkSource - файл есть и читается.
func checkSource(name, path string) error {
	info, err := os.Stat(path)
	if os.IsNotExist(err) || (err == nil && info.IsDir()) {
		return &Error{Kind: KindFileRejected, Code: "file_missing", Message: "file not found: " + path, Field: name}
	}
	if err != nil {
		return unreadable(name, err)
	}
	file, err := os.Open(path)
	if err != nil {
		return unreadable(name, err)
	}
	defer file.Close()
	if _, err = file.Read(make([]byte, 1)); err != nil && err != io.EOF {
		return unreadable(name, err)
	}
	return nil
}

// unreadable - ошибка чтения своего файла: не обрыв связи, повтор её не исправит.
func unreadable(field string, cause error) error {
	return &Error{Kind: KindFileRejected, Code: "file_unreadable", Message: "the file cannot be read: " + cause.Error(), Field: field, cause: cause}
}

// diskBody запоминает ошибку чтения файла: http.Client вернул бы её как сбой связи. Поле названо, а не встроено:
// иначе io.Copy взял бы WriteTo файла в обход Read.
type diskBody struct {
	file   *os.File
	failed atomic.Pointer[error]
}

func (b *diskBody) Read(p []byte) (int, error) {
	n, err := b.file.Read(p)
	if err != nil && err != io.EOF {
		b.failed.Store(&err)
	}
	return n, err
}

func (b *diskBody) Close() error { return b.file.Close() }

// putOnce - одна попытка: причина обрыва (повторить) или окончательная ошибка.
func (c *Client) putOnce(ctx context.Context, target slot, path string) (error, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, unreadable("", err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	body := &diskBody{file: file}
	req, err := http.NewRequestWithContext(ctx, "PUT", target.URL, body)
	if err != nil {
		return nil, err
	}
	for name, value := range target.Headers {
		req.Header.Set(name, value)
	}
	req.ContentLength = info.Size()
	if info.Size() == 0 {
		req.Body = http.NoBody
	}
	reply, err := c.http.Do(req)
	if failed := body.failed.Load(); failed != nil {
		if err == nil {
			reply.Body.Close()
		}
		return nil, unreadable("", *failed)
	}
	if err != nil {
		return err, nil
	}
	defer reply.Body.Close()
	_, _ = io.Copy(io.Discard, reply.Body)
	switch {
	case reply.StatusCode < 300:
		return nil, nil
	case reply.StatusCode < 500 && reply.StatusCode != 408 && reply.StatusCode != 429:
		return nil, &Error{Kind: KindRequestFailed, Code: fmt.Sprintf("storage_%d", reply.StatusCode), Message: fmt.Sprintf("the storage refused the file: HTTP %d", reply.StatusCode), Status: reply.StatusCode}
	}
	return fmt.Errorf("HTTP %d", reply.StatusCode), nil
}

// Quote - цена задания после загрузки, без списания.
func (c *Client) Quote(ctx context.Context, task string) (*Quote, error) {
	var out Quote
	_, err := c.call(ctx, "POST", "/quote", map[string]string{"task": task}, &out, 0)
	return &out, ofTask(err, task)
}

// Confirm - «файл на месте»: сервер проверяет файл, считает цену, списывает кредиты и запускает задание. Ответ 202 -
// задание ждёт свободного потока (waiting): повторять подтверждение не нужно. Повтор после обрыва безопасен.
func (c *Client) Confirm(ctx context.Context, task string) (*Confirmation, error) {
	var out Confirmation
	_, err := c.call(ctx, "POST", "/tasks/"+task+"/confirm", nil, &out, 0)
	return &out, ofTask(err, task)
}

// Create - адрес, передача и подтверждение: задание запущено или ждёт в очереди.
func (c *Client) Create(ctx context.Context, file string, o *CreateOptions) (*Confirmation, error) {
	up, err := c.Upload(ctx, file, o)
	if err != nil {
		return nil, err
	}
	return c.Confirm(ctx, up.Task)
}

// Status - состояние задания.
func (c *Client) Status(ctx context.Context, task string) (*Task, error) {
	var out Task
	_, err := c.call(ctx, "GET", "/tasks/"+task, nil, &out, 0)
	return &out, ofTask(err, task)
}

// Wait ждёт готовности. По умолчанию без предела по времени, в том числе в очереди (waiting); timeout - свой срок
// (ошибка KindWaitTimeout, задание продолжается). Обрыв связи и ответы 500-504 не ошибка: запросы хода повторяются.
// Отмена ctx прерывает ожидание. В любой ошибке - номер задания (Error.Task).
func (c *Client) Wait(ctx context.Context, task string, on func(Progress), timeout time.Duration) (*Task, error) {
	current, err := c.wait(ctx, task, on, timeout)
	return current, ofTask(err, task)
}

func (c *Client) wait(ctx context.Context, task string, on func(Progress), timeout time.Duration) (*Task, error) {
	var deadline time.Time
	if timeout > 0 {
		deadline = time.Now().Add(timeout)
	}
	watch := &watcher{task: task, on: on}
	lost := 0
	for {
		var current Task
		_, err := c.call(ctx, "GET", "/tasks/"+task, nil, &current, 1)
		if err != nil {
			if IsKind(err, KindRateLimited) && ctx.Err() == nil {
				if perr := c.pauseRefusedPoll(ctx, err, deadline, task); perr != nil {
					return nil, perr
				}
				continue
			}
			// Сбой сервера не теряет оплаченное задание.
			var failure *Error
			broken := errors.As(err, &failure) && failure.Status >= 500
			if !(broken || IsKind(err, KindConnectionLost)) || ctx.Err() != nil {
				return nil, err
			}
			lost++
			text := reconnecting
			watch.emit(watch.percent(), "reconnecting", &text, nil)
			delay := c.backoff(min(lost, 6))
			if broken {
				delay = max(delay, c.minPoll)
			}
			if perr := pause(ctx, delay, deadline, task); perr != nil {
				return nil, perr
			}
			continue
		}
		lost = 0
		watch.ofStatus(&current)
		if current.State == "done" {
			return &current, nil
		}
		if current.State == "failed" || current.State == "cancelled" || current.State == "expired" {
			return nil, failed(&current, task)
		}
		wait := c.pollInterval
		if wait == 0 {
			wait = 15 * time.Second
			if current.RetryAfter != nil {
				wait = seconds(*current.RetryAfter)
			}
		}
		if perr := pause(ctx, max(wait, c.minPoll), deadline, task); perr != nil {
			return nil, perr
		}
	}
}

// pauseRefusedPoll: опрос чаще раза в 2 секунды - выполнить пожелание сервера (RetryAfter), а не падать.
func (c *Client) pauseRefusedPoll(ctx context.Context, err error, deadline time.Time, task string) error {
	wait := c.minPoll
	var refused *Error
	if errors.As(err, &refused) && refused.RetryAfter != nil {
		wait = max(wait, seconds(*refused.RetryAfter))
	}
	return pause(ctx, wait, deadline, task)
}

func pause(ctx context.Context, d time.Duration, deadline time.Time, task string) error {
	if !deadline.IsZero() && time.Now().Add(d).After(deadline) {
		return &Error{Kind: KindWaitTimeout, Code: "wait_timeout", Message: "the wait limit is over, the task goes on: " + task, Task: task}
	}
	return sleep(ctx, d)
}

func failed(current *Task, task string) *Error {
	e := &Error{Kind: KindTaskFailed, Code: current.State, Message: "the task is " + current.State, Task: task, State: current.State}
	if current.Reason != nil {
		e.Code, e.Message = current.Reason.Code, current.Reason.Text
	}
	return e
}

// CreateAndWait - главный вызов: создать видео и дождаться. Task.URL - ссылка на созданное видео (живёт 24 часа).
func (c *Client) CreateAndWait(ctx context.Context, file string, o *CreateOptions) (*Task, error) {
	if o == nil {
		o = &CreateOptions{}
	}
	created, err := c.Create(ctx, file, o)
	if err != nil {
		return nil, err
	}
	return c.Wait(ctx, created.Task, o.OnProgress, o.Timeout)
}

// Download скачивает созданное видео в path потоком. Принимает номер готового задания или ссылку из Task.URL.
func (c *Client) Download(ctx context.Context, taskOrURL, path string) (string, error) {
	link := taskOrURL
	if _, err := url.ParseRequestURI(taskOrURL); err != nil || !strings.HasPrefix(taskOrURL, "http") {
		current, serr := c.Status(ctx, taskOrURL)
		// Сразу после Wait этот запрос статуса идёт раньше, чем разрешает сервер.
		for IsKind(serr, KindRateLimited) && ctx.Err() == nil {
			if perr := c.pauseRefusedPoll(ctx, serr, time.Time{}, taskOrURL); perr != nil {
				return "", ofTask(perr, taskOrURL)
			}
			current, serr = c.Status(ctx, taskOrURL)
		}
		if serr != nil {
			return "", serr
		}
		if current.State != "done" || current.URL == nil {
			return "", &Error{Kind: KindRequestFailed, Code: "not_ready", Message: "the video is not ready: " + current.State, Task: taskOrURL}
		}
		saved, err := c.save(ctx, *current.URL, path)
		return saved, ofTask(err, taskOrURL)
	}
	return c.save(ctx, link, path)
}

// save - скачивание по ссылке с повторами.
func (c *Client) save(ctx context.Context, link, path string) (string, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return "", err
	}
	for attempt := 1; ; attempt++ {
		failure, err := c.downloadOnce(ctx, link, path)
		if err != nil {
			return "", err
		}
		if failure == nil {
			return path, nil
		}
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		if attempt >= c.maxAttempts {
			return "", lostError("the download was interrupted", failure)
		}
		if serr := sleep(ctx, c.backoff(attempt)); serr != nil {
			return "", serr
		}
	}
}

func (c *Client) downloadOnce(ctx context.Context, link, path string) (error, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", link, nil)
	if err != nil {
		return nil, err
	}
	reply, err := c.http.Do(req)
	if err != nil {
		return err, nil
	}
	defer reply.Body.Close()
	if reply.StatusCode >= 500 {
		return fmt.Errorf("HTTP %d", reply.StatusCode), nil
	}
	if reply.StatusCode >= 400 {
		return nil, &Error{Kind: KindRequestFailed, Code: fmt.Sprintf("download_%d", reply.StatusCode), Message: fmt.Sprintf("download refused: HTTP %d", reply.StatusCode), Status: reply.StatusCode}
	}
	part := path + ".part"
	out, err := os.Create(part)
	if err != nil {
		return nil, err
	}
	_, copyErr := io.Copy(out, reply.Body)
	closeErr := out.Close()
	if copyErr != nil {
		return copyErr, nil
	}
	if closeErr != nil {
		return nil, closeErr
	}
	return nil, os.Rename(part, path)
}

// Cancel - отмена одного задания; повтор даёт те же значения. Refunded - возвращённые кредиты.
func (c *Client) Cancel(ctx context.Context, task string) (*Cancelled, error) {
	var out Cancelled
	_, err := c.call(ctx, "POST", "/tasks/"+task+"/cancel", nil, &out, 0)
	return &out, ofTask(err, task)
}

// CancelMany - отмена пачкой: до 100 номеров за запрос, длинный список библиотека делит сама. Отказ по номеру
// (not_found) - в CancelItem.Error, а не ошибка. Возвращает результаты по номерам и баланс после последней пачки.
// При ошибке очередной пачки результаты уже отменённых заданий возвращаются вместе с ошибкой.
func (c *Client) CancelMany(ctx context.Context, tasks []string) ([]CancelItem, float64, error) {
	items := make([]CancelItem, 0, len(tasks))
	balance := 0.0
	for start := 0; start < len(tasks); start += batchSize {
		batch := tasks[start:min(start+batchSize, len(tasks))]
		var out struct {
			Results []struct {
				Task     string   `json:"task"`
				State    *string  `json:"state"`
				Refunded *float64 `json:"refunded"`
				Error    *struct {
					Code string `json:"code"`
				} `json:"error"`
			} `json:"results"`
			Balance float64 `json:"balance"`
		}
		if _, err := c.call(ctx, "POST", "/tasks/cancel", map[string]any{"tasks": batch}, &out, 0); err != nil {
			return items, balance, err
		}
		for _, row := range out.Results {
			item := CancelItem{Task: row.Task, State: row.State}
			if row.Refunded != nil {
				item.Refunded = *row.Refunded
			}
			if row.Error != nil {
				item.Error = row.Error.Code
			}
			items = append(items, item)
		}
		balance = out.Balance
	}
	return items, balance, nil
}

// File - один файл для CreateMany с файлами настроек «из запроса».
type File struct {
	Path  string
	Files map[string]string
}

// CreateMany создаёт видео из череды файлов, которую вызывающий подаёт в канал files любой длины и закрывает по концу.
// Одновременно идёт не больше concurrency заданий (по умолчанию 100 - пул потоков аккаунта); файлы берутся по одному,
// память от числа файлов не растёт. Итоги приходят по мере готовности; канал итогов закрывается, когда все файлы
// обработаны или ctx отменён. Ошибка файла - в Outcome.Err, номер задания - в поле Task этой ошибки.
//
// Отказ по пределу (rate_limited, too_many_uploads) - не ошибка файла: библиотека
// ждёт срок сервера и повторяет тот же шаг, новые файлы на это время не берёт. Функция on получает состояние
// rate_limited. Отмена ctx прерывает это ожидание.
func (c *Client) CreateMany(ctx context.Context, files <-chan File, concurrency int, timeout time.Duration, on func(Progress)) <-chan Outcome {
	if concurrency < 1 {
		concurrency = 100
	}
	out := make(chan Outcome, concurrency)
	go func() {
		defer close(out)
		var group sync.WaitGroup
		slots := make(chan struct{}, concurrency)
		closed := &gate{}
	feed:
		for {
			select {
			case <-ctx.Done():
				break feed
			case slots <- struct{}{}:
			}
			if closed.wait(ctx) != nil {
				break
			}
			select {
			case <-ctx.Done():
				break feed
			case item, ok := <-files:
				if !ok {
					break feed
				}
				group.Add(1)
				go func(item File) {
					defer group.Done()
					defer func() { <-slots }()
					task, err := c.one(ctx, closed, item, timeout, on)
					out <- Outcome{File: item.Path, Task: task, Err: err}
				}(item)
			}
		}
		group.Wait()
	}()
	return out
}

// one - один файл череды: адрес и передача, подтверждение, ожидание.
func (c *Client) one(ctx context.Context, closed *gate, item File, timeout time.Duration, on func(Progress)) (*Task, error) {
	var up *Upload
	err := c.through(ctx, closed, on, "", func() (err error) {
		up, err = c.Upload(ctx, item.Path, &CreateOptions{Files: item.Files, OnProgress: on})
		return err
	})
	if err != nil {
		return nil, err
	}
	err = c.through(ctx, closed, on, up.Task, func() error {
		_, err := c.Confirm(ctx, up.Task)
		return err
	})
	if err != nil {
		return nil, err
	}
	return c.Wait(ctx, up.Task, on, timeout)
}

// gate - общая пауза череды после отказа по пределу: пока срок сервера не вышел, новые файлы не берутся и шаги ждут.
type gate struct {
	mu    sync.Mutex
	until time.Time
}

func (g *gate) hold(d time.Duration) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if next := time.Now().Add(d); next.After(g.until) {
		g.until = next
	}
}

// wait ждёт конца паузы; ошибка - отмена ctx.
func (g *gate) wait(ctx context.Context) error {
	for {
		g.mu.Lock()
		left := time.Until(g.until)
		g.mu.Unlock()
		if left <= 0 {
			return ctx.Err()
		}
		if err := sleep(ctx, left); err != nil {
			return err
		}
	}
}

// through - шаг череды через общую паузу: отказ по пределу ждёт срок сервера и повторяет тот же шаг.
func (c *Client) through(ctx context.Context, closed *gate, on func(Progress), task string, step func() error) error {
	var refusal *Error
	for {
		if err := closed.wait(ctx); err != nil {
			if refusal != nil {
				return refusal
			}
			return ofTask(err, task)
		}
		err := step()
		if !IsKind(err, KindRateLimited) || !errors.As(err, &refusal) {
			return err
		}
		delay := limitPause
		if refusal.RetryAfter != nil && *refusal.RetryAfter > 0 {
			delay = seconds(*refusal.RetryAfter)
		}
		closed.hold(max(delay, c.retryDelay))
		if on != nil {
			text := refusal.Message
			on(Progress{State: "rate_limited", Text: &text, Task: task})
		}
	}
}

type watcher struct {
	task string
	on   func(Progress)
	last *Progress
}

func (w *watcher) percent() int {
	if w.last == nil {
		return 0
	}
	return w.last.Percent
}

func (w *watcher) ofStatus(current *Task) {
	percent := current.Progress
	if current.State == "done" {
		percent = 100
	}
	var position *int
	if current.State == "waiting" {
		position = current.QueuePosition
	}
	w.emit(percent, current.State, current.StatusText, position)
}

func (w *watcher) emit(percent int, state string, text *string, position *int) {
	event := Progress{Percent: percent, State: state, Text: text, QueuePosition: position, Task: w.task}
	previous := w.last
	w.last = &event
	if w.on != nil && (previous == nil || !same(previous, &event)) {
		w.on(event)
	}
}

func same(a, b *Progress) bool {
	return a.Percent == b.Percent && a.State == b.State && eq(a.Text, b.Text) && eq(a.QueuePosition, b.QueuePosition)
}

func eq[T comparable](a, b *T) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}
