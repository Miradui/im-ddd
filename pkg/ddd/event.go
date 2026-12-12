package ddd

import "time"

// DomainEvent represents an immutable technical contract for events emitted by aggregates.
type DomainEvent interface {
	EventID() string
	EventType() string
	AggregateID() string
	OccurredAt() time.Time
}

// BaseEvent provides a reusable implementation of DomainEvent that domain events can embed.
type BaseEvent struct {
	id          string
	eventType   string
	aggregateID string
	occurredAt  time.Time
}

// NewBaseEvent creates a BaseEvent with UTC timestamp normalization.
func NewBaseEvent(id, eventType, aggregateID string, occurredAt time.Time) BaseEvent {
	return BaseEvent{
		id:          id,
		eventType:   eventType,
		aggregateID: aggregateID,
		occurredAt:  occurredAt.UTC(),
	}
}

func (e BaseEvent) EventID() string       { return e.id }
func (e BaseEvent) EventType() string     { return e.eventType }
func (e BaseEvent) AggregateID() string   { return e.aggregateID }
func (e BaseEvent) OccurredAt() time.Time { return e.occurredAt }
