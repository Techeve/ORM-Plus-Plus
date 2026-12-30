package orm

import (
	"context"
	"errors"
	"fmt"
	"net"
	"runtime/debug"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// aggregateError: Ein einzelnes Aggregat lässt sich nicht falten oder speichern.
// Worker und Rebuild machen mit den übrigen weiter.
type aggregateError struct{ error }

func (e aggregateError) Unwrap() error { return e.error }

// aggregateFault kennzeichnet einen Fehler als den eines Aggregats; Kontext- und
// Netzfehler bleiben, was sie sind.
func aggregateFault(err error) error {
	var netErr net.Error
	if err == nil || errors.Is(err, context.Canceled) || errors.As(err, &netErr) {
		return err
	}
	return aggregateError{err}
}

// isAggregateError erkennt auch, wenn die Datenbank nur diese Daten ablehnt.
func isAggregateError(err error) bool {
	var own aggregateError
	var lite *sqlite.Error
	switch {
	case errors.As(err, &own), rejectsData(err):
		return true
	case errors.As(err, &lite):
		switch lite.Code() & 0xff {
		case sqlite3.SQLITE_TOOBIG, sqlite3.SQLITE_CONSTRAINT, sqlite3.SQLITE_MISMATCH:
			return true
		}
	}
	return false
}

// withoutPanic macht aus einer Panik in fremdem Code (Apply, Upcaster, Handler)
// einen Fehler mit der Stelle.
func withoutPanic(fn func() error) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = aggregateError{fmt.Errorf("orm: Panik: %v\n%s", p, debug.Stack())}
		}
	}()
	return fn()
}

// named ist, was zu einem Aggregat gehört.
type named interface{ aggregateID() string }

func (r aggRef) aggregateID() string { return r.id }

// guarded führt fn aus und nennt im Fehler das Aggregat.
func guarded[T named](item T, fn func(T) error) error {
	if err := withoutPanic(func() error { return fn(item) }); err != nil {
		return fmt.Errorf("orm: Aggregat %s: %w", item.aggregateID(), err)
	}
	return nil
}

// keepGoing führt fn je Aggregat aus; ein kaputtes hält die übrigen nicht auf.
func keepGoing[T named](items []T, fn func(T) error) error {
	var broken []error
	for _, item := range items {
		err := guarded(item, fn)
		if err != nil && !isAggregateError(err) {
			return err
		}
		broken = append(broken, err)
	}
	return errors.Join(broken...)
}

// eachAggregate führt write je Aggregat in der Transaktion h aus und nimmt nur
// zurück, was ein kaputtes geschrieben hat; deren Fehler stehen in broken.
// Erst der Fehlerfall kostet einen Sicherungspunkt je Aggregat.
func eachAggregate[T named](ctx context.Context, h Handle, items []T, write func(T) error) (broken []error, err error) {
	err = atomically(ctx, h, func() error {
		for _, item := range items {
			if err := guarded(item, write); err != nil {
				return err
			}
		}
		return nil
	})
	if !isAggregateError(err) {
		return nil, err
	}
	for _, item := range items {
		err := atomically(ctx, h, func() error { return guarded(item, write) })
		switch {
		case isAggregateError(err):
			broken = append(broken, err)
		case err != nil:
			return nil, err
		}
	}
	return broken, nil
}
