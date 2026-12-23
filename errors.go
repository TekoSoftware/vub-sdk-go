// Ошибки библиотеки: у каждой есть текст, код сервера и Kind - одно и то же имя во всех пяти языках.

package vub

import (
	"errors"
	"fmt"
)

// Виды ошибок (поле Error.Kind).
const (
	KindInvalidKey          = "invalid_key"
	KindAccessDenied        = "access_denied"
	KindInsufficientCredits = "insufficient_credits"
	KindKeyDailyLimit       = "key_daily_limit"
	KindCreditTimeout       = "credit_timeout"
	KindTooManyCancels      = "too_many_cancels"
	KindCancelTimeout       = "cancel_timeout"
	KindBusy                = "busy"
	KindRateLimited         = "rate_limited"
	KindFileRejected        = "file_rejected"
	KindTaskFailed          = "task_failed"
	KindConnectionLost      = "connection_lost"
	KindWaitTimeout         = "wait_timeout"
	KindRequestFailed       = "request_failed"
)

// Error - ошибка библиотеки. Kind - вид; Code - код сервера; Message - текст сервера.
//
// Для KindInsufficientCredits и KindKeyDailyLimit заполнены Price (цена по расчёту сервера; резерв равен цене), Reserve (всегда пусто:
// резерва по размеру файла нет), Balance или Remaining и LiftedByTopUp;
// RequestID - идентификатор запроса от сервера, его называют поддержке вместе с номером задания; RetryAfter -
// срок до новой попытки в секундах (у KindCreditTimeout, KindCancelTimeout, KindBusy). У KindTaskFailed заполнены Task и
// State (failed, cancelled, expired). После KindWaitTimeout задание продолжается: Client.Wait(task) дождётся его дальше.
type Error struct {
	Kind          string
	Code          string
	Message       string
	Status        int
	Field         string
	RetryAfter    *float64
	Task          string
	State         string
	Price         *float64
	Reserve       *float64
	Balance       *float64
	Remaining     *float64
	LiftedByTopUp *bool
	RequestID     string
	cause         error
}

func (e *Error) Error() string {
	line := e.Message
	if e.Code != "" {
		line = fmt.Sprintf("%s: %s", e.Code, e.Message)
	}
	if e.RequestID != "" {
		line = fmt.Sprintf("%s (request_id: %s)", line, e.RequestID)
	}
	return line
}

func (e *Error) Unwrap() error { return e.cause }

// IsKind сообщает, есть ли в цепочке err ошибка библиотеки указанного вида.
func IsKind(err error, kind string) bool {
	var found *Error
	return errors.As(err, &found) && found.Kind == kind
}

// ofTask - любая ошибка после выдачи номера задания несёт этот номер. Ошибка не библиотеки (отмена ctx, диск)
// оборачивается: errors.Is по причине работает как прежде.
func ofTask(err error, task string) error {
	if err == nil {
		return nil
	}
	var e *Error
	if errors.As(err, &e) {
		if e.Task == "" {
			e.Task = task
		}
		return err
	}
	return &Error{Kind: KindRequestFailed, Code: "interrupted", Message: err.Error(), Task: task, cause: err}
}

type apiError struct {
	Code          string   `json:"code"`
	Message       string   `json:"message"`
	Field         *string  `json:"field"`
	Price         *float64 `json:"price"`
	Reserve       *float64 `json:"reserve"`
	Balance       *float64 `json:"balance"`
	Remaining     *float64 `json:"remaining"`
	RetryAfter    *float64 `json:"retry_after"`
	LiftedByTopUp *bool    `json:"lifted_by_top_up"`
	RequestID     string   `json:"request_id"`
}

func fromResponse(status int, raw apiError, pause *float64, header string) *Error {
	code := raw.Code
	if code == "" {
		code = fmt.Sprintf("http_%d", status)
	}
	message := raw.Message
	if message == "" {
		message = code
	}
	after := raw.RetryAfter
	if after == nil {
		after = pause
	}
	ident := raw.RequestID
	if ident == "" {
		ident = header // идентификатор запроса из заголовка, если в теле ошибки его нет
	}
	e := &Error{Kind: KindRequestFailed, Code: code, Message: message, Status: status, RetryAfter: after, RequestID: ident}
	if raw.Field != nil {
		e.Field = *raw.Field
	}
	switch code {
	case "invalid_key":
		e.Kind = KindInvalidKey
	case "insufficient_rights", "access_closed", "api_disabled":
		e.Kind = KindAccessDenied
	case "insufficient_credits", "key_daily_limit":
		e.Kind = KindInsufficientCredits
		if code == "key_daily_limit" {
			e.Kind = KindKeyDailyLimit
		}
		e.Price, e.Reserve, e.Balance, e.Remaining = raw.Price, raw.Reserve, raw.Balance, raw.Remaining
		lifted := code == "insufficient_credits"
		if raw.LiftedByTopUp != nil {
			lifted = *raw.LiftedByTopUp
		}
		e.LiftedByTopUp = &lifted
	case "credit_timeout":
		e.Kind = KindCreditTimeout
		lifted := true
		if raw.LiftedByTopUp != nil {
			lifted = *raw.LiftedByTopUp
		}
		e.LiftedByTopUp = &lifted
	case "too_many_cancels":
		e.Kind = KindTooManyCancels
	case "cancel_timeout":
		e.Kind = KindCancelTimeout
	case "busy", "storage_unavailable":
		e.Kind = KindBusy
	case "rate_limited", "too_many_uploads":
		e.Kind = KindRateLimited
	case "too_large", "upload_missing", "file_missing", "unexpected_file", "invalid_field":
		e.Kind = KindFileRejected
	}
	return e
}
